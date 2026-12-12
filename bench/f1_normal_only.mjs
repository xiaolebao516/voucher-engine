#!/usr/bin/env node
/**
 * F1 normal-only local material generator and offline evidence gate.
 * No Docker API, process launch, network access, host commands, MQ publishing,
 * fault injection, reset, cleanup, or migration in this program.
 * Node >=20; run from a disposable review working directory, NOT an existing run.
 *
 * Local inputs (never commit generated materials):
 * f1-normal-inputs/load_ids.py: exact client blob from pinned tool commit.
 * f1-normal-inputs/{old,candidate}/init.sql: exact business-tree file.
 * f1-normal-inputs/{old,candidate}/app.jar + build.json:
 *   {"business_sha":"<fixed SHA>","jar_sha256":"<independently verified build digest>"}
 * Build provenance remains an external review gate, not authenticated by a JSON field.
 *
 * Commands: prepare old|candidate correctness 1
 *           prepare old|candidate performance 1|2|3
 *           before <generated-run-name>
 *           verify <generated-run-name>
 *           compare <old-run-1> <old-run-2> <old-run-3> <candidate-run-1> <candidate-run-2> <candidate-run-3>
 * Only local files are read/written. No generated Compose file may be started
 * without a separate review and explicit execution authorization. Never attach
 * to existing stacks. Use exactly the generated project name and no overlays.
 * The supplied Compose config is a candidate, not a tested runtime binding.
 *
 * After independent fresh-stack identity, image ID, build/file pin and runtime
 * checks, an authorized operator can collect the fixed audit services' stdout
 * as out/before-db.tsv, before-redis.tsv, before-mq.json and corresponding
 * after-* files. Before snapshot must follow the fixed warmup service (normal business API,
 * fresh isolated stack only, after independent identity verification). The normal probe requires the local
 * before.ok file created by this tool. Its only HTTP traffic is the existing
 * client's normal GET/POST flow; no target or scenario switch is exposed.
 *
 * out/environment.json (locally collected, independently reviewed):
 * {"project":..., "business_sha":..., "jar_sha256":...,
 *  "image_ids":{mysql,redis,rabbitmq,app,probe},"fresh_isolated":true,
 *  "single_app":true,"no_published_ports":true,"effective_isolation":"REPEATABLE-READ",
 *  "isolation_evidence":"<local read-only evidence reference>",
 *  "identity_evidence":"<local read-only evidence reference>",
 *  "timezone":"Asia/Shanghai","schema_compatibility_verified":true,
 *  "schema_evidence":"<one-time synthetic schema compatibility evidence>",
 *  "hardware_fingerprint":"<stable sanitized hardware/settings fingerprint>"}
 * The program checks fields, not the authenticity of that evidence. Global or
 * a new management session alone is NOT effective app isolation evidence.
 *
 * out/timing.json after load: {"drain_sec":0,"verify_wait_sec":...,
 * "sql_per_order":..., "transactions_per_order":...,"metrics_evidence":"...",
 * "queue_evidence":"<raw queue snapshots/timestamps reference>",
 * "queue_samples":[{"elapsed_sec":0,"ready":0,"unacked":0}, ...]}
 * Required only for performance, not for first correctness rounds. Use the exact
 * read-only collection and timing contract in spec/F1_NORMAL_LOCAL_HANDOFF.md.
 * Metrics are app-account Questions and instrumented transaction events per order,
 * including app background work, not exact consumer-only counts.
 * Measurement-only (owner's 18:29 ruling): stage "performance" collects
 * data, never grades speed or recommends replacement. Before a timed run,
 * f1-normal-inputs/measurement.json must contain correctness_old,
 * correctness_candidate and authorization_reference (actual separate owner
 * execution authorization, not a placeholder). Both correctness runs are
 * rechecked, and the exact tested JARs/hardware remain bound. No thresholds.
 *
 * Limits: only single app / four consumers, RR, ordinary unique-user order-only
 * flow. This is fast-path coverage only, not evidence of exercised F1 claim
 * branches or normal fallback, other isolation, multi-instance, or F2-F4. Uncertain/failed requests are not eligible clean comparison rounds.
 */
import fs from "node:fs";
import path from "node:path";
import crypto from "node:crypto";
const PINS={
  "old": {
    "sha": "a3f5c490ca07b08a5ff4578ffa4336f32a8bcbbf",
    "schema": "4fbe7707954395cf527fd1334c531c186a4fad93"
  },
  "candidate": {
    "sha": "72ad48c7ab49829bb99afaec199fd2b02226ebcc",
    "schema": "40c138ba717d0a27d7f3a5aab9104ee06e5beee2"
  },
  "client": {
    "commit": "5c453ec2a5100709be545085bc152ac75a436b4a",
    "blob": "830b495177c7f0bd666fee9bcdbff983d0b7684f"
  },
  "images": {
    "mysql": "7dcddc01f13bab2f15cde676d44d01f61fc9f99fe7785e86196dfc07d358ae2b",
    "redis": "7f7d30b7fdd09467bac58198a1f166dd69789d348d4fe859cccb20e0cf287fbe",
    "rabbitmq": "606d8c0d6b3c18d1da9afc53bc7cdb2a8d5486df91b5a9830e9e07626c9ae281",
    "app": "d5ba8a33c5ed157816c148ec3010926438430d197cd435324c9ef17fd86df75f",
    "probe": "2f17fc044b579bab302c2e8054d3a686e2cb9a83de48e70534b94cd8ebbe06a9"
  }
};
const QUEUES=["order.create.queue","order.delay.queue","order.retry.5s.queue","order.retry.30s.queue","order.dlq.queue","order.timeout.dlq"];
const STOCK=1000000,BUCKETS=16,CONC=16;
function need(ok,message){if(!ok)throw Error(message)}

function integer(n){return Number.isSafeInteger(n)&&n>=0}

function checkSnapshot(s,initial,run){
  need(s&&s.project===run.project&&s.marker===run.project,"snapshot identity missing or mismatched");
  need(s.mysql_version==="8.0.46"||String(s.mysql_version).startsWith("8.0.46-"),"MySQL version mismatch");
  need(s.global_isolation==="REPEATABLE-READ"&&s.session_isolation==="REPEATABLE-READ","DB snapshot isolation mismatch");
  need(s.double1===true&&s.buffer_pool_bytes===268435456,"DB runtime settings mismatch");
  need(s.redis_aof==="yes"&&s.redis_maxmemory===268435456&&s.redis_policy==="noeviction","Redis runtime settings mismatch");
  need(s.pending_outbox===0&&s.consume_log===0&&s.refund_members===0,"pending work or refund outside order-only scope");
  need(s.queues&&Object.keys(s.queues).sort().join("|")===QUEUES.slice().sort().join("|"),"incomplete queue inventory");
  for(const name of QUEUES){const q=s.queues[name];need(q.durable===true&&q.ready===0&&q.unacked===0&&q.messages===0,"queue not settled: "+name); if(name==="order.create.queue")need(q.consumers===4,"consumer count mismatch")}
  need(Array.isArray(s.buckets)&&s.buckets.length===BUCKETS,"missing bucket rows");
  const stocks=new Map();
  for(const b of s.buckets){need(integer(b.id)&&b.id<BUCKETS&&integer(b.stock)&&!stocks.has(b.id),"invalid or duplicate bucket");stocks.set(b.id,b.stock)}
  need(Array.isArray(s.orders)&&Array.isArray(s.redis_users)&&integer(s.redis_stock),"missing reconciliation evidence");
  const ids=new Set(),users=new Set(),used=Array(BUCKETS).fill(0);
  for(const o of s.orders){
    need(typeof o.id==="string"&&/^[1-9]\d*$/.test(o.id)&&typeof o.user==="string"&&/^[1-9]\d*$/.test(o.user),"invalid order/user ID");
    need(o.voucher===1&&o.status===0&&integer(o.bucket)&&o.bucket<BUCKETS,"unexpected voucher, state or bucket");
    need(!ids.has(o.id)&&!users.has(o.user),"duplicate order or user/voucher");
    ids.add(o.id);users.add(o.user);used[o.bucket]++;
  }
  const ru=new Set(s.redis_users);
  need(ru.size===s.redis_users.length&&ru.size===users.size&&[...users].every(u=>ru.has(u)),"Redis user membership mismatch");
  let total=0;
  for(let i=0;i<BUCKETS;i++){need(stocks.get(i)+used[i]===STOCK/BUCKETS,"bucket conservation mismatch: "+i);total+=stocks.get(i)}
  need(total===STOCK-ids.size&&s.redis_stock===total,"DB/Redis stock conservation mismatch");
  if(initial)need(ids.size===0&&total===STOCK,"initial state is not fresh");
  return {orders:ids.size,ids,users,stock:total};
}

function checkNormal(run,before,after,client,confirmed,uncertain){
  need(run&&PINS[run.arm]?.sha===run.business_sha&&["correctness","performance"].includes(run.stage),"invalid version/stage");
  const a=checkSnapshot(before,true,run),b=checkSnapshot(after,false,run);
  need(a.orders===0&&client.concurrency===CONC&&client.respect_conn_close===true,"client settings mismatch");
  need(client.cats&&Object.values(client.cats).every(integer)&&integer(client.total)&&Object.values(client.cats).reduce((x,y)=>x+y,0)===client.total,"response totals mismatch");
  const success=client.cats.success;
  need(integer(success)&&success>0&&success===client.total,"normal round not entirely confirmed; classify/investigate, not a passing round");
  if(run.stage==="correctness")need(client.total===1024,"correctness round count mismatch");
  need(client.confirmed_ids===success&&client.uncertain===0&&uncertain.length===0&&confirmed.length===success,"incomplete or uncertain response ledger");
  need(new Set(confirmed).size===confirmed.length&&b.ids.size===confirmed.length&&confirmed.every(id=>b.ids.has(id)),"confirmed/persisted order-ID set mismatch");
  need([...b.users].every(u=>BigInt(u)>=50000000n&&BigInt(u)<50000000n+BigInt(client.total)),"order outside ordinary client user range");
  const hist=client.by_cat?.success?.hist?.resp;
  need(Array.isArray(hist)&&hist.length>0&&hist.every(x=>Array.isArray(x)&&x.length===2&&integer(x[0])&&integer(x[1])&&x[1]>0)&&hist.reduce((n,x)=>n+x[1],0)===success,"missing full-response histogram");
  const sorted=hist.slice().sort((x,y)=>x[0]-y[0]);
  const percentile=p=>{let n=0;const rank=Math.floor(success*p/100);for(const [us,count] of sorted){n+=count;if(n>rank)return us/1000}throw Error("invalid histogram rank")};
  need(Number.isFinite(client.elapsed)&&client.elapsed>0,"invalid elapsed time");
  return {orders:b.orders,stock:b.stock,success_qps:success/client.elapsed,p95_ms:percentile(95),p99_ms:percentile(99),inject_sec:client.elapsed};
}

function config(project,stage){
  const net=["isolated"], profile=["audit"];
  const attach=(image,extra={})=>({image,pull_policy:"never",restart:"no",networks:net,...extra,environment:{TZ:"Asia/Shanghai",...(extra.environment||{})}});
  const dbEnv={MYSQL_DATABASE:"voucher_f1normal",MYSQL_USER:"f1app",MYSQL_PASSWORD:"${F1_DB_PASSWORD:?synthetic only}",MYSQL_ROOT_PASSWORD:"${F1_ROOT_PASSWORD:?synthetic only}"};
  const mqEnv={RABBITMQ_DEFAULT_USER:"f1normal",RABBITMQ_DEFAULT_PASS:"${F1_MQ_PASSWORD:?synthetic only}",RABBITMQ_DEFAULT_VHOST:"f1normal"};
  const auditEnv={MYSQL_PWD:"${F1_AUDIT_PASSWORD:?synthetic only}"};
  const sql=["START TRANSACTION READ ONLY",
    "SELECT 'marker',run_id FROM f1_normal_marker",
    "SELECT 'db',VERSION(),@@global.transaction_isolation,@@session.transaction_isolation,@@global.innodb_flush_log_at_trx_commit,@@global.sync_binlog,@@global.innodb_buffer_pool_size",
    "SELECT 'bucket',bucket_id,stock FROM tb_voucher_stock_bucket WHERE voucher_id=1 ORDER BY bucket_id",
    "SELECT 'order',id,user_id,voucher_id,stock_bucket_id,status FROM tb_voucher_order ORDER BY id",
    "SELECT 'pending',COUNT(*) FROM tb_local_message",
    "SELECT 'consume',COUNT(*) FROM tb_mq_consume_log","COMMIT"].join(";");
  // Fixed read-only app-account observations. Separate from reconciliation queries.
  const metricSql=[
    "SELECT 'server',VERSION(),@@global.performance_schema,@@global.time_zone,@@session.time_zone,@@global.transaction_isolation,@@session.transaction_isolation",
    "SELECT 'instrument',NAME,ENABLED,TIMED FROM performance_schema.setup_instruments WHERE NAME='transaction'",
    "SELECT 'consumer',NAME,ENABLED FROM performance_schema.setup_consumers WHERE NAME IN ('global_instrumentation','thread_instrumentation','events_transactions_current') ORDER BY NAME",
    "SELECT 'questions',COUNT(*),COALESCE(SUM(CAST(VARIABLE_VALUE AS UNSIGNED)),0) FROM performance_schema.status_by_account WHERE USER='f1app' AND VARIABLE_NAME='Questions'",
    "SELECT 'transactions',COUNT(*),COALESCE(SUM(COUNT_STAR),0) FROM performance_schema.events_transactions_summary_by_account_by_event_name WHERE USER='f1app' AND EVENT_NAME='transaction'",
    "SELECT 'app_session',t.PROCESSLIST_ID,v.VARIABLE_NAME,v.VARIABLE_VALUE FROM performance_schema.threads t JOIN performance_schema.variables_by_thread v ON v.THREAD_ID=t.THREAD_ID WHERE t.PROCESSLIST_USER='f1app' AND v.VARIABLE_NAME IN ('transaction_isolation','time_zone') ORDER BY t.PROCESSLIST_ID,v.VARIABLE_NAME",
    "SELECT 'app_transaction',t.PROCESSLIST_ID,e.EVENT_ID,e.STATE,e.ISOLATION_LEVEL,e.AUTOCOMMIT FROM performance_schema.threads t JOIN performance_schema.events_transactions_current e ON e.THREAD_ID=t.THREAD_ID WHERE t.PROCESSLIST_USER='f1app' ORDER BY t.PROCESSLIST_ID"
  ].join(";");
  const services={
    mysql:attach("mysql:8.0",{environment:dbEnv,command:["--transaction-isolation=REPEATABLE-READ","--innodb-flush-log-at-trx-commit=1","--sync-binlog=1","--innodb-buffer-pool-size=268435456","--default-time-zone=+08:00","--performance-schema=ON","--performance-schema-instrument=transaction=ON","--performance-schema-consumer-events-transactions-current=ON"],volumes:["dbdata:/var/lib/mysql","./schema.sql:/docker-entrypoint-initdb.d/01-f1.sql:ro"],healthcheck:{test:["CMD","mysqladmin","ping","-h","127.0.0.1"],interval:"2s",timeout:"3s",retries:90}}),
    redis:attach("redis:7-alpine",{command:["redis-server","--appendonly","yes","--maxmemory","256mb","--maxmemory-policy","noeviction"],volumes:["redisdata:/data"],healthcheck:{test:["CMD","redis-cli","ping"],interval:"2s",timeout:"3s",retries:60}}),
    rabbitmq:attach("rabbitmq:3.13-management-alpine",{environment:mqEnv,volumes:["mqdata:/var/lib/rabbitmq"],healthcheck:{test:["CMD","rabbitmq-diagnostics","-q","ping"],interval:"3s",timeout:"5s",retries:60}}),
    app:attach("eclipse-temurin:17-jre",{networks:{isolated:{aliases:["f1-normal-app"]}},depends_on:{mysql:{condition:"service_healthy"},redis:{condition:"service_healthy"},rabbitmq:{condition:"service_healthy"}},entrypoint:["java","-jar","/app/app.jar"],volumes:["./app.jar:/app/app.jar:ro"],environment:{SPRING_DATASOURCE_URL:"jdbc:mysql://mysql:3306/voucher_f1normal?useSSL=false&allowPublicKeyRetrieval=true&rewriteBatchedStatements=true&serverTimezone=Asia/Shanghai",JAVA_TOOL_OPTIONS:"-Duser.timezone=Asia/Shanghai",SPRING_DATASOURCE_USERNAME:"f1app",SPRING_DATASOURCE_PASSWORD:"${F1_DB_PASSWORD:?synthetic only}",SPRING_DATASOURCE_HIKARI_MAXIMUM_POOL_SIZE:"10",SPRING_DATASOURCE_HIKARI_TRANSACTION_ISOLATION:"TRANSACTION_REPEATABLE_READ",SPRING_DATA_REDIS_HOST:"redis",SPRING_DATA_REDIS_PORT:"6379",SPRING_RABBITMQ_HOST:"rabbitmq",SPRING_RABBITMQ_PORT:"5672",SPRING_RABBITMQ_USERNAME:"f1normal",SPRING_RABBITMQ_PASSWORD:"${F1_MQ_PASSWORD:?synthetic only}",SPRING_RABBITMQ_VIRTUAL_HOST:"f1normal",SECKILL_RATE_LIMIT_ENABLED:"false",SECKILL_ORDER_CONSUMER_CONCURRENCY:"4",SECKILL_ORDER_CONSUMER_BATCH_SIZE:"250",SECKILL_ORDER_CONSUMER_PREFETCH:"500",SECKILL_ORDER_CONSUMER_RECEIVE_TIMEOUT_MS:"10",SERVER_PORT:"8081"}}),
    warmup:attach("python:3.12-slim",{profiles:["setup"],entrypoint:["python","-c","import pathlib, urllib.request; assert not pathlib.Path('/out/before.ok').exists(); opener=urllib.request.build_opener(urllib.request.ProxyHandler({})); req=urllib.request.Request('http://f1-normal-app:8081/api/voucher/1/warmup',method='POST'); response=opener.open(req,timeout=10); assert response.status==200; response.close()"],volumes:["./out:/out:ro"]}),
    probe:attach("python:3.12-slim",{profiles:["normal"],depends_on:{app:{condition:"service_started"}},entrypoint:["python","/work/probe.py"],environment:{TARGET_HOST:"f1-normal-app",TARGET_PORT:"8081",LOAD_PROC_ID:"0",F1_RUN_PROJECT:project},volumes:["./probe.py:/work/probe.py:ro","./load_ids.py:/work/load_ids.py:ro","./out:/out"]}),
    "db-audit":attach("mysql:8.0",{profiles:profile,entrypoint:["mysql","--host=mysql","--user=f1audit","--database=voucher_f1normal","--batch","--raw","--skip-column-names","--execute",sql],environment:auditEnv}),
    "metrics-audit":attach("mysql:8.0",{profiles:profile,entrypoint:["mysql","--host=mysql","--user=f1audit","--database=voucher_f1normal","--batch","--raw","--skip-column-names","--execute",metricSql],environment:auditEnv}),
    "redis-audit":attach("redis:7-alpine",{profiles:profile,entrypoint:["sh","-ec","printf 'stock\\t'; redis-cli -h redis --raw GET seckill:stock:1; printf 'aof\\t'; redis-cli -h redis --raw CONFIG GET appendonly | tail -n 1; printf 'maxmemory\\t'; redis-cli -h redis --raw CONFIG GET maxmemory | tail -n 1; printf 'policy\\t'; redis-cli -h redis --raw CONFIG GET maxmemory-policy | tail -n 1; printf 'refund\\t'; redis-cli -h redis --raw SCARD seckill:refund:1; printf 'users\\n'; redis-cli -h redis --raw SMEMBERS seckill:order:1"]}),
    "mq-audit":attach("python:3.12-slim",{profiles:profile,entrypoint:["python","/work/mq_audit.py"],environment:{F1_MQ_PASSWORD:"${F1_MQ_PASSWORD:?synthetic only}"},volumes:["./mq_audit.py:/work/mq_audit.py:ro"]})
  };
  return {name:project,services,networks:{isolated:{internal:true}},volumes:{dbdata:{},redisdata:{},mqdata:{}}};
}

function parseSnapshot(db,redis,mq,run){
  const s={project:run.project,buckets:[],orders:[],redis_users:[],queues:{}};
  const lines=db.trim().split(/\r?\n/);let marker=0,meta=0,pending=0,consume=0;
  const nat=x=>{need(typeof x==="string"&&/^\d+$/.test(x)&&integer(Number(x)),"invalid numeric snapshot field");return Number(x)};
  for(const line of lines){const x=line.split("\t");switch(x[0]){
    case "marker":need(x.length===2&&++marker===1,"invalid marker");s.marker=x[1];break;
    case "db":need(x.length===7&&++meta===1,"invalid db metadata");[s.mysql_version,s.global_isolation,s.session_isolation]=x.slice(1,4);s.double1=x[4]==="1"&&x[5]==="1";s.buffer_pool_bytes=nat(x[6]);break;
    case "bucket":need(x.length===3,"invalid bucket row");s.buckets.push({id:nat(x[1]),stock:nat(x[2])});break;
    case "order":need(x.length===6&&x[4]!=="NULL","invalid order row");s.orders.push({id:x[1],user:x[2],voucher:nat(x[3]),bucket:nat(x[4]),status:nat(x[5])});break;
    case "pending":need(x.length===2&&++pending===1,"invalid pending count");s.pending_outbox=nat(x[1]);break;
    case "consume":need(x.length===2&&++consume===1,"invalid consume count");s.consume_log=nat(x[1]);break;
    default:throw Error("unexpected SQL audit output");
  }}
  need(marker===1&&meta===1&&pending===1&&consume===1,"incomplete SQL snapshot");
  const rl=redis.trimEnd().split(/\r?\n/);need(rl.length>=6&&rl[5]==="users","incomplete Redis snapshot");
  const val=(i,k)=>{const x=rl[i].split("\t");need(x.length===2&&x[0]===k&&x[1]!=="","invalid Redis "+k);return x[1]};
  s.redis_stock=nat(val(0,"stock"));s.redis_aof=val(1,"aof");s.redis_maxmemory=nat(val(2,"maxmemory"));s.redis_policy=val(3,"policy");s.refund_members=nat(val(4,"refund"));s.redis_users=rl.slice(6).filter(Boolean);
  need(mq&&mq.vhost==="f1normal"&&Array.isArray(mq.queues),"invalid MQ snapshot");
  for(const q of mq.queues){need(typeof q.name==="string"&&!Object.hasOwn(s.queues,q.name),"duplicate MQ queue");s.queues[q.name]={durable:q.durable,ready:q.messages_ready,unacked:q.messages_unacknowledged,messages:q.messages,consumers:q.consumers}}
  return s;
}

function compareResults(old,neu){
  need(old.length===3&&neu.length===3,"need three rounds per arm");
  const a=old[0],all=[...old,...neu];
  need(all.every(x=>x.stage==="performance"&&x.config_fingerprint===a.config_fingerprint&&x.effective_isolation==="REPEATABLE-READ"&&x.hardware_fingerprint===a.hardware_fingerprint&&x.evidence_status==="COMPLETE"&&x.correctness_verified===true),"incomparable or incomplete evidence");
  need(old.every(x=>x.arm==="old"&&x.business_sha===PINS.old.sha)&&neu.every(x=>x.arm==="candidate"&&x.business_sha===PINS.candidate.sha)&&new Set(all.map(x=>x.project)).size===6&&new Set(old.map(x=>x.round)).size===3&&new Set(neu.map(x=>x.round)).size===3,"round identity mismatch");
  const median=(xs,key)=>xs.map(x=>x[key]).sort((u,v)=>u-v)[1];
  const stats={};
  for(const k of ["persisted_tps","interface_qps","success_qps","p95_ms","p99_ms","sql_per_order","transactions_per_order","queue_ready_sampled_peak","queue_unacked_sampled_peak","drain_sec"]){
    need(all.every(x=>Number.isFinite(x[k])&&x[k]>=0),"missing metric: "+k);
    const l=median(old,k),r=median(neu,k);
    stats[k]={old_median:l,candidate_median:r,change_pct:l===0?null:100*(r/l-1),old_range:[Math.min(...old.map(x=>x[k])),Math.max(...old.map(x=>x[k]))],candidate_range:[Math.min(...neu.map(x=>x[k])),Math.max(...neu.map(x=>x[k]))]};
  }
  return {evidence_status:"COMPARABLE",scope:"normal unique-user c16, measurement only",rounds:{old:old.slice().sort((x,y)=>x.round-y.round),candidate:neu.slice().sort((x,y)=>x.round-y.round)},statistics:stats};
}
function queueObservation(timing){
  const q=timing.queue_samples;
  need(typeof timing.queue_evidence==="string"&&timing.queue_evidence.trim().length>0&&Array.isArray(q)&&q.length>=2,"missing queue sampling evidence");
  need(q.every((x,i)=>Number.isFinite(x.elapsed_sec)&&x.elapsed_sec>=0&&(i===0||x.elapsed_sec>q[i-1].elapsed_sec)&&integer(x.ready)&&integer(x.unacked)),"invalid queue observations");
  need(q[0].ready===0&&q[0].unacked===0&&q.at(-1).ready===0&&q.at(-1).unacked===0,"queue observations lack settled endpoints");
  return {queue_ready_sampled_peak:Math.max(...q.map(x=>x.ready)),queue_unacked_sampled_peak:Math.max(...q.map(x=>x.unacked)),queue_sample_count:q.length};
}

const INPUT=path.resolve("f1-normal-inputs"),OUTPUT=path.resolve("f1-normal-local");
const sha256=b=>crypto.createHash("sha256").update(b).digest("hex");
const blob=b=>crypto.createHash("sha1").update("blob "+b.length+"\0").update(b).digest("hex");
const json=p=>JSON.parse(fs.readFileSync(p,"utf8"));
const write=(p,x)=>fs.writeFileSync(p,x,{flag:"wx",mode:0o600});
const jwrite=(p,x)=>write(p,JSON.stringify(x,null,2)+"\n");
const lines=p=>fs.readFileSync(p,"utf8").split(/\r?\n/).filter(Boolean);
function located(n){need(/^ve-f1normal-(old|candidate)-(correctness|performance)-[123]-[a-f0-9]{24}$/.test(n),"invalid generated run name");return path.join(OUTPUT,n)}
function configFingerprint(stage){return sha256(JSON.stringify({config:config("fixed-project",stage),client:PINS.client.blob,stock:STOCK,buckets:BUCKETS,concurrency:CONC,phase:stage}))}
function openRun(n){
  const dir=located(n),m=json(path.join(dir,"manifest.json"));
  need(m.project===n&&PINS[m.arm]?.sha===m.business_sha&&["correctness","performance"].includes(m.stage)&&m.config_fingerprint===configFingerprint(m.stage)&&m.config_sha256===sha256(fs.readFileSync(path.join(dir,"compose.json")))&&m.config_sha256===sha256(JSON.stringify(config(n,m.stage),null,2)+"\n"),"run manifest/config mismatch");
  for(const [file,digest] of Object.entries(m.files)){need(["app.jar","schema.sql","load_ids.py","probe.py","mq_audit.py"].includes(file)&&sha256(fs.readFileSync(path.join(dir,file)))===digest,"material hash mismatch")}
  need(Object.keys(m.files).length===5&&m.files["app.jar"]===m.jar_sha256,"missing file pins");
  const e=json(path.join(dir,"out","environment.json"));
  need(e.project===n&&e.business_sha===m.business_sha&&e.jar_sha256===m.jar_sha256&&e.fresh_isolated===true&&e.single_app===true&&e.no_published_ports===true,"identity/provenance gate not met");
  need(Object.keys(PINS.images).every(k=>String(e.image_ids?.[k]).replace(/^sha256:/,"")===PINS.images[k]),"local image identity mismatch");
  need(e.timezone==="Asia/Shanghai"&&e.schema_compatibility_verified===true&&typeof e.schema_evidence==="string"&&e.schema_evidence.length>0,"timezone/schema preflight evidence missing");
  need(e.effective_isolation==="REPEATABLE-READ"&&typeof e.isolation_evidence==="string"&&e.isolation_evidence.length>0&&typeof e.identity_evidence==="string"&&e.identity_evidence.length>0&&typeof e.hardware_fingerprint==="string"&&e.hardware_fingerprint.length>0,"missing independently checked runtime evidence");
  return {dir,m,e};
}
function snapshot(dir,tag,m){const d=path.join(dir,"out");return parseSnapshot(fs.readFileSync(path.join(d,tag+"-db.tsv"),"utf8"),fs.readFileSync(path.join(d,tag+"-redis.tsv"),"utf8"),json(path.join(d,tag+"-mq.json")),m)}
function verify(n){
  const {dir,m,e}=openRun(n),out=path.join(dir,"out");
  need(fs.readFileSync(path.join(out,"before.ok"),"utf8").trim()===n,"before gate missing");
  const result=checkNormal(m,snapshot(dir,"before",m),snapshot(dir,"after",m),json(path.join(out,"client.json")),lines(path.join(out,"confirmed.txt")),lines(path.join(out,"uncertain.txt")));
  if(m.stage==="correctness")return {verdict:"PASS",scope:"ordinary unique-user fast-path correctness only; F1 claim branches not established",project:n,arm:m.arm,stage:m.stage,round:m.round,business_sha:m.business_sha,config_fingerprint:m.config_fingerprint,hardware_fingerprint:e.hardware_fingerprint,effective_isolation:e.effective_isolation,orders:result.orders,stock:result.stock};
  const timing=json(path.join(out,"timing.json"));
  need(Number.isFinite(timing.drain_sec)&&timing.drain_sec>=0&&Number.isFinite(timing.verify_wait_sec)&&timing.verify_wait_sec>=0,"missing drain/verification timing");
  need(Number.isFinite(timing.sql_per_order)&&timing.sql_per_order>0&&Number.isFinite(timing.transactions_per_order)&&timing.transactions_per_order>0&&typeof timing.metrics_evidence==="string"&&timing.metrics_evidence.trim().length>0,"missing measurement counter evidence");
  return {evidence_status:"COMPLETE",correctness_verified:true,scope:"ordinary unique-user measurement only",project:n,arm:m.arm,stage:m.stage,round:m.round,business_sha:m.business_sha,jar_sha256:m.jar_sha256,config_fingerprint:m.config_fingerprint,hardware_fingerprint:e.hardware_fingerprint,effective_isolation:e.effective_isolation,...result,interface_qps:result.success_qps,confirmed_orders:result.orders,uncertain_responses:0,settled_queues:true,inventory_reconciled:true,persisted_tps:result.orders/(result.inject_sec+timing.drain_sec),drain_sec:timing.drain_sec,verify_wait_sec:timing.verify_wait_sec,sql_per_order:timing.sql_per_order,transactions_per_order:timing.transactions_per_order,...queueObservation(timing),measurement_sha256:m.measurement_sha256};
}
function measurementBinding(){
  const bytes=fs.readFileSync(path.join(INPUT,"measurement.json")),a=JSON.parse(bytes.toString("utf8"));
  need(typeof a.authorization_reference==="string"&&a.authorization_reference.trim().length>0,"separate execution authorization reference required");
  need(Object.keys(a).sort().join("|")==="authorization_reference|correctness_candidate|correctness_old","measurement input accepts only authorization and correctness references");
  const o=verify(a.correctness_old),c=verify(a.correctness_candidate);
  need(o.verdict==="PASS"&&c.verdict==="PASS"&&o.arm==="old"&&c.arm==="candidate"&&o.stage==="correctness"&&c.stage==="correctness"&&o.hardware_fingerprint===c.hardware_fingerprint&&o.config_fingerprint===c.config_fingerprint,"paired correctness gate not satisfied");
  return {digest:sha256(bytes),hardware:o.hardware_fingerprint,jars:{old:openRun(a.correctness_old).m.jar_sha256,candidate:openRun(a.correctness_candidate).m.jar_sha256}};
}
const probeSource=(stage)=>`import os, pathlib, subprocess, sys
out=pathlib.Path("/out")
if not (out/"before.ok").is_file() or (out/"before.ok").read_text(encoding="utf-8").strip()!=os.environ.get("F1_RUN_PROJECT") or (out/"client.json").exists():
    raise SystemExit("refusing unapproved or already used normal probe")
if os.environ.get("TARGET_HOST") != "f1-normal-app" or os.environ.get("TARGET_PORT") != "8081":
    raise SystemExit("refusing target")
args=[sys.executable,"/work/load_ids.py","16","${stage==="correctness"?"1024":"20"}","--users=unique","--proc-id=0","--ids-out","/out/confirmed.txt","--uncertain-out","/out/uncertain.txt"]
${stage==="performance"?'args.append("--duration")':""}
with (out/"client.json").open("x",encoding="utf-8") as f:
    result=subprocess.run(args,stdout=f,check=False)
raise SystemExit(result.returncode)
`;
const mqSource=`import os, json, urllib.request, base64
request=urllib.request.Request("http://rabbitmq:15672/api/queues/f1normal")
value="f1normal:"+os.environ["F1_MQ_PASSWORD"]
request.add_header("Authorization","Basic "+base64.b64encode(value.encode()).decode())
opener=urllib.request.build_opener(urllib.request.ProxyHandler({}))
with opener.open(request,timeout=10) as response:
    rows=json.load(response)
fields=("name","durable","messages_ready","messages_unacknowledged","messages","consumers")
print(json.dumps({"vhost":"f1normal","queues":[{k:r[k] for k in fields} for r in rows]}))
`;
function prepare(arm,stage,round){
  need(Object.hasOwn(PINS,arm)&&["old","candidate"].includes(arm)&&["correctness","performance"].includes(stage)&&integer(round)&&round>=1&&round<=(stage==="correctness"?1:3),"invalid fixed arm/stage/round");
  const approved=stage==="performance"?measurementBinding():null;
  const src=path.join(INPUT,arm),build=json(path.join(src,"build.json")),jar=fs.readFileSync(path.join(src,"app.jar")),init=fs.readFileSync(path.join(src,"init.sql")),client=fs.readFileSync(path.join(INPUT,"load_ids.py"));
  need(build.business_sha===PINS[arm].sha&&build.jar_sha256===sha256(jar),"jar provenance/digest mismatch");
  if(approved)need(approved.jars[arm]===build.jar_sha256,"measurement JAR differs from accepted correctness JAR");
  need(blob(init)===PINS[arm].schema&&blob(client)===PINS.client.blob,"source blob mismatch");
  const project="ve-f1normal-"+arm+"-"+stage+"-"+round+"-"+crypto.randomBytes(12).toString("hex"),dir=located(project);
  const initText=init.toString("utf8");need(initText.startsWith("USE voucher_engine;"),"unexpected init header");
  const key=()=>crypto.randomBytes(24).toString("hex");
  const db=key(),root=key(),mq=key(),audit=key();
  const schema=initText.replace(/^USE voucher_engine;/,"USE voucher_f1normal;")+"\n"+
    "CREATE TABLE f1_normal_marker(run_id VARCHAR(100) PRIMARY KEY);\nINSERT INTO f1_normal_marker VALUES ('"+project+"');\n"+
    "UPDATE tb_voucher SET stock=0,stock_bucket_count=16,status=1,begin_time='2020-01-01 00:00:00',end_time='2099-12-31 23:59:59',expire_seconds=86400 WHERE id=1;\n"+
    "INSERT INTO tb_voucher_stock_bucket(voucher_id,bucket_id,stock) VALUES "+Array.from({length:16},(_,i)=>"(1,"+i+",62500)").join(",")+";\n"+
    "CREATE USER 'f1audit'@'%' IDENTIFIED BY '"+audit+"'; GRANT SELECT ON voucher_f1normal.* TO 'f1audit'@'%';\n"+
    ["setup_instruments","setup_consumers","status_by_account","events_transactions_summary_by_account_by_event_name","threads","variables_by_thread","events_transactions_current"].map(t=>"GRANT SELECT ON performance_schema."+t+" TO 'f1audit'@'%';\n").join("");
  const ct=client.toString("utf8");need(ct.includes('if HOST != "ve-p0v-app" or PORT != 8081:'),"client target guard not found");
  const bound=ct.replace('if HOST != "ve-p0v-app" or PORT != 8081:','if HOST != "f1-normal-app" or PORT != 8081:');
  const compose=JSON.stringify(config(project,stage),null,2)+"\n";
  fs.mkdirSync(OUTPUT,{recursive:true});if(!fs.existsSync(path.join(OUTPUT,".gitignore")))write(path.join(OUTPUT,".gitignore"),"*\n");fs.mkdirSync(dir,{mode:0o700});fs.mkdirSync(path.join(dir,"out"),{mode:0o700});
  const materials={"app.jar":jar,"schema.sql":schema,"load_ids.py":bound,"probe.py":probeSource(stage),"mq_audit.py":mqSource};
  for(const [name,data] of Object.entries(materials))write(path.join(dir,name),data);
  write(path.join(dir,".env"),"F1_DB_PASSWORD="+db+"\nF1_ROOT_PASSWORD="+root+"\nF1_MQ_PASSWORD="+mq+"\nF1_AUDIT_PASSWORD="+audit+"\n");
  write(path.join(dir,"compose.json"),compose);
  const fingerprint=configFingerprint(stage);
  jwrite(path.join(dir,"manifest.json"),{project,arm,stage,round,business_sha:PINS[arm].sha,jar_sha256:build.jar_sha256,config_sha256:sha256(compose),config_fingerprint:fingerprint,files:Object.fromEntries(Object.entries(materials).map(([n,v])=>[n,sha256(v)])),expected_image_ids:PINS.images,measurement_sha256:approved?.digest??null,expected_hardware:approved?.hardware??null});
  console.log(JSON.stringify({project,stage,arm,prepared:true,execution_authorized:false,required_next:"independent fresh-stack binding and owner authorization; do not commit local materials"}));
}
try{
 const [cmd,...args]=process.argv.slice(2);
 if(cmd==="prepare"&&args.length===3)prepare(args[0],args[1],Number(args[2]));
 else if(cmd==="before"&&args.length===1){const {dir,m,e}=openRun(args[0]);if(m.stage==="performance"){const binding=measurementBinding();need(m.expected_hardware===e.hardware_fingerprint&&e.hardware_fingerprint===binding.hardware&&m.measurement_sha256===binding.digest&&m.jar_sha256===binding.jars[m.arm],"measurement authorization/correctness/identity drift");}checkSnapshot(snapshot(dir,"before",m),true,m);write(path.join(dir,"out","before.ok"),m.project+"\n");console.log(JSON.stringify({preflight:"EVIDENCE_CHECK_ONLY",project:m.project}));}
 else if(cmd==="verify"&&args.length===1)console.log(JSON.stringify(verify(args[0]),null,2));
 else if(cmd==="compare"&&args.length===6){const {digest,hardware,jars}=measurementBinding(),rs=args.map(verify);need(rs.every(r=>r.measurement_sha256===digest&&r.hardware_fingerprint===hardware&&r.jar_sha256===jars[r.arm]),"measurement binding mismatch");console.log(JSON.stringify(compareResults(rs.slice(0,3),rs.slice(3)),null,2));}
 else throw Error("use prepare, before, verify or compare with fixed documented arguments");
}catch(e){console.error(JSON.stringify({evidence_status:"INCOMPLETE_OR_INVALID",reason:e.message}));process.exitCode=2;}
