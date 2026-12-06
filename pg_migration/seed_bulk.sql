-- 补灌 task_run / task_run_state / log：给还没有 Task 的 Flow Run 各挂一个已完成的 Task。
-- 三张表只有真实 Worker 跑过 Flow 才有数据，空壳 Deployment 的调度压测不会写它们；
-- 但迁移里在大表上建索引 / 改约束的耗时恰恰取决于这些表的体量，所以要灌到生产的量级。
-- JSON 字段照抄真实 Worker 跑出来的那一行，保证 Server 读出来不报错。
--
-- 用法：psql -v task_runs=300000 -v events=1000000 -f seed_bulk.sql（由 seed.sh 调用）
--
-- 注意：3.x 里 task_key 的形态是 "crunch-<hash>"，不是 "<文件名>.py:<函数名>"，
-- 所以模板按 task_key like 'crunch-%' 找，不能写死文件路径。

begin;

-- 模板：一行真实 Worker 跑出来的已完成 Task，以及它对应的状态行
create temporary table seed_template on commit drop as
select * from task_run where task_key like 'crunch-%' and state_type = 'COMPLETED' limit 1;

create temporary table seed_template_state on commit drop as
select ts.* from task_run_state ts join task_run tr on tr.state_id = ts.id
where tr.task_key like 'crunch-%' and tr.state_type = 'COMPLETED' limit 1;

create temporary table seed_task_runs on commit drop as
select gen_random_uuid() as id, fr.id as flow_run_id, fr.expected_start_time
from flow_run fr
where fr.flow_id in (select id from flow where name = 'lab-churn-noop')
  and fr.expected_start_time is not null
  and not exists (select 1 from task_run tr where tr.flow_run_id = fr.id)
order by fr.expected_start_time
limit :task_runs;

-- task_run 本体：一个已完成的 Task，耗时 2 秒
insert into task_run (
    id, created, updated, name, state_type, run_count, expected_start_time, start_time, end_time,
    total_run_time, task_key, dynamic_key, empirical_policy, task_inputs, tags,
    flow_run_id, state_name, state_timestamp, flow_run_run_count
)
select
    s.id, s.expected_start_time, s.expected_start_time, 'crunch-' || left(s.id::text, 3), 'COMPLETED', 1,
    s.expected_start_time, s.expected_start_time, s.expected_start_time + interval '2 seconds',
    interval '2 seconds', t.task_key, '0', t.empirical_policy, t.task_inputs,
    '[]'::jsonb,
    s.flow_run_id, 'Completed', s.expected_start_time + interval '2 seconds', 0
from seed_task_runs s
cross join seed_template t;

-- Task 的状态行：照抄模板的状态详情，但 task_run_id / flow_run_id 指回它自己和它的 Flow Run
insert into task_run_state (id, created, updated, type, "timestamp", name, state_details, task_run_id)
select
    gen_random_uuid(), tr.end_time, tr.end_time, 'COMPLETED', tr.end_time, 'Completed',
    ts.state_details - 'task_run_id' - 'flow_run_id' - 'child_flow_run_id'
        || jsonb_build_object('task_run_id', tr.id, 'flow_run_id', tr.flow_run_id),
    tr.id
from task_run tr
join seed_task_runs s on s.id = tr.id
cross join seed_template_state ts;

update task_run tr
set state_id = ts.id
from task_run_state ts
where ts.task_run_id = tr.id and tr.state_id is null;

-- 日志：每个 Task 一行，再给每个 Flow Run 补一行收尾日志
insert into log (id, created, updated, name, level, flow_run_id, task_run_id, message, "timestamp")
select gen_random_uuid(), tr.start_time, tr.start_time, 'prefect.task_runs', 20, tr.flow_run_id, tr.id,
       'crunch(0) line 0: something happened', tr.end_time
from task_run tr
join seed_task_runs s on s.id = tr.id;

insert into log (id, created, updated, name, level, flow_run_id, message, "timestamp")
select gen_random_uuid(), fr.updated, fr.updated, 'prefect.flow_runner', 20, fr.id,
       'Finished in state ' || coalesce(fr.state_name, 'Scheduled'), fr.updated
from flow_run fr
where fr.flow_id in (select id from flow where name = 'lab-churn-noop')
  and not exists (select 1 from log l where l.flow_run_id = fr.id);

-- ---------------------------------------------------------------- 补灌 events / event_resources
-- 事件风暴由 Server 异步批量落库：机器忙不过来时 broker 的订阅队列（上限 1 万）一满就丢，
-- 库里实际留下的 events 可能远少于提交量。这里按真实行复制到目标行数：
-- 每份换新的 id，occurred / received / recorded 往前挪若干小时（留在 7 天保留期内，重启 Server 后不会被清掉）。
create temporary table seed_event_plan on commit drop as
select greatest(ceil(:events::numeric / greatest(count(*), 1)), 1)::int as copies from events;

create temporary table seed_event_copies on commit drop as
select e.id as old_id, gen_random_uuid() as new_id, g.n * interval '1 hour' as shift
from events e
cross join generate_series(1, (select copies from seed_event_plan)) as g(n);

insert into events (occurred, event, resource_id, resource, related_resource_ids, related, payload,
                    received, recorded, follows, id)
select e.occurred - c.shift, e.event, e.resource_id, e.resource, e.related_resource_ids, e.related, e.payload,
       e.received - c.shift, e.recorded - c.shift, e.follows, c.new_id
from seed_event_copies c
join events e on e.id = c.old_id;

insert into event_resources (occurred, resource_id, resource_role, resource, event_id)
select er.occurred - c.shift, er.resource_id, er.resource_role, er.resource, c.new_id
from event_resources er
join seed_event_copies c on c.old_id = er.event_id;

commit;
