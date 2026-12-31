// Exercise the packaged executable via protocol 1 with two independent hosts,
// no accounts, cloud drives, external traffic or live media directories.
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { writeFileSync, mkdtempSync, readFileSync, rmSync } from "node:fs";
import { createServer } from "node:https";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { setTimeout as wait } from "node:timers/promises";

const [binary, cert, key] = process.argv.slice(2);
const directory = mkdtempSync(join(tmpdir(), "novamesh-"));
const tls = {cert: readFileSync(cert), key: readFileSync(key)};
const base = "/novamesh";
const peers = [];
// Optional Linux stress case. Pass --large after the key, inside the same
// memory-limited container. Generate one SDK page at a time.
const cached = process.argv.includes("--cached");
const large = cached || process.argv.includes("--large");
function catalogPage(type, {cursor = 0, limit}) {
  const count = {Movie:10000,Series:5000,Episode:100000}[type];
  const nextCursor = Math.min(count, cursor+limit);
  const items = Array.from({length:nextCursor-cursor}, (_,i) => {
    const n = cursor+i+1;
    const dir = "/ssd/strm/剧集/巡游星海 ("+n+")/";
    return {type,id:String(n+{Movie:200000,Series:100000,Episode:0}[type]),libraryId:"7",
      name:"巡游星海 "+n,providerIds:{Tmdb:String(n)},path:dir+(type==="Series"?"":"sample.strm")};
  });
  return {items,nextCursor,hasMore:nextCursor<count};
}

async function host(name, movie, episode) {
  const dataDir = join(directory, name);
  const pending = new Map();
  let child, seq = 0, reads = 0, details = 0;
  const send = msg => child.stdin.write(JSON.stringify({jsonrpc:"2.0", ...msg}) + "\n");
  const rpc = (method, params) => new Promise((resolve, reject) => {
    const id = ++seq;
    pending.set(id, msg => msg.error ? reject(Error(msg.error.message)) : resolve(msg.result));
    send({id, method, params});
  });
  const guide = async () => (await rpc("task.run", {key:"SetupGuide", runId:String(seq)})).message;

  async function start() {
    child = spawn(binary, [], {env:{...process.env, SSL_CERT_FILE:cert}, stdio:["pipe","pipe","inherit"]});
    createInterface({input:child.stdout}).on("line", line => {
      const {method, params, id, result, error} = JSON.parse(line);
      if (!method) {
        pending.get(id)({result,error});
        pending.delete(id);
      } else if (method === "host.items.list") {
        reads++;
        const [type] = params.types;
        assert.deepEqual(params.libraryIds, ["7"]);
        if (large) return send({id,result:catalogPage(type,params)});
        const tmdb = type === "Movie" ? movie : "50";
        const local = join(dataDir,type+".strm");
        writeFileSync(local,"/videos/"+name+(type==="Episode"?".S01E0"+episode:"")+".mkv");
        const item = {path:local,libraryId:"7", type, name:name+type, id:type+"-1", providerIds:{Tmdb:tmdb}};
        send({id,result:{items:[item],hasMore:false}});
      } else if (method === "host.item") {
        if (large) {
          details++;
          const n = Number(params.itemId)-1;
          const series = 1+Math.floor(n/20);
          return send({id,result:{libraryId:"7",type:"Episode",id:params.itemId,seriesId:String(100000+series),
            seasonNumber:1,episodeNumber:n%20+1,
            path:"/ssd/strm/剧集/巡游星海 ("+series+")/Season 01/巡游星海.S01E"+String(n%20+1).padStart(2,"0")+".strm"}});
        }
        assert.equal(params.itemId,"Episode-1");
        send({id,result:{libraryId:"7", type:"Episode", id:params.itemId, seriesId:"Series-1",
          seasonNumber:1, episodeNumber:episode}});
      } else if (id != null) throw Error("Unexpected SDK request: " + method);
    });
    await rpc("initialize",{protocol:1,server:{id:name},plugin:{id:"novamesh",dataDir}});
  }
  async function stop() {
    const finished = once(child,"close");
    child.stdin.end();
    const [code] = await finished;
    assert.equal(code,0);
  }

  // The host owns admin authentication. The HTTPS listener below exposes
  // only the peer routes, without an admin user or browser-only headers.
  async function admin(path, form) {
    const url = new URL(base+path,"http://localhost");
    const route = url.pathname.replace(/\/(settings|friends|share)\/[^/]+$/, "/$1/{action}")
      .replace("settings/{action}", "settings/{service}");
    const response = await rpc("http",{
      method:form?"POST":"GET", user:{isAdmin:true}, path:url.pathname, route,
      query:Object.fromEntries([...url.searchParams].map(([k,v])=>[k,[v]])),
      headers:{"Content-Type":["application/x-www-form-urlencoded"]},
      body:Buffer.from(new URLSearchParams(form).toString()).toString("base64")
    });
    assert.equal(response.status,200,path);
    return Buffer.from(response.body||"", "base64").toString();
  }
  const server = createServer(tls, async (req,res) => {
    const url = new URL(req.url,"https://127.0.0.1");
    const path = url.pathname;
    assert.ok(path.startsWith(base+"/v1/"));
    const headers = {};
    if (req.headers["x-novamesh-token"]) headers["X-Novamesh-Token"] = [req.headers["x-novamesh-token"]];
    if (req.headers["if-none-match"]) headers["If-None-Match"] = [req.headers["if-none-match"]];
    const chunks = [];
    for await (const chunk of req) chunks.push(chunk);
    const r = await rpc("http",{method:req.method, path, route:path, query:Object.fromEntries([...url.searchParams].map(([k,v])=>[k,[v]])), headers, body:Buffer.concat(chunks).toString("base64")});
    res.writeHead(r.status,r.headers);
    res.end(Buffer.from(r.body||"", "base64"));
  });
  server.listen(0,"127.0.0.1");
  await once(server,"listening");
  peers.push(async()=>{server.close();server.closeAllConnections();await stop()});
  const origin = "https://127.0.0.1:" + server.address().port;
  await start();
  assert.match(await guide(),/主机名/);
  assert.equal(reads,0);
  await admin("/settings/setup",{alias:name,public:origin});
  assert.match(await guide(),/勾选/);
  await admin("/settings/profile",{section:"identity",alias:name,public:origin,minutes:cached?"60":"0",indexEpisodes:"on",...(cached?{cacheEpisodes:"on"}:{})});
  const selection=(await admin("/settings")).match(/name="selection" value="([^"]+)"/)[1];
  if (large) {
    for (let pass=1; pass<=2; pass++) {
      const start = Date.now();
      if (pass===1) await admin("/settings/libraries",{library:"7",selection});
      else if (cached) await rpc("task.run",{key:"CatalogSync",runId:String(seq)});
      else await admin("/refresh",{});
      while ((await guide()).includes("片单同步中")) await wait(200);
      assert.match(await guide(),/邀请链接/);
      assert.equal(details,cached?100000:pass*100000);
      const peak = readFileSync("/proc/"+child.pid+"/status","utf8").match(/VmHWM:\s+(\d+)/)[1]/1024;
      console.log({pass,details,elapsedSeconds:(Date.now()-start)/1000,peakRSSMiB:peak});
      assert.ok(peak<256);
    }
    return;
  }
  await admin("/settings/libraries",{library:"7",selection});
  for (let i=0;i<100 && !(await guide()).includes("邀请链接");i++) await wait(50);
  assert.match(await guide(),/邀请链接/);
  assert.equal(reads,3);
  const restart=async()=>{
    await stop();
    await start();
    assert.equal(reads,3,"manual mode must not scan at startup");
  };
  return {admin,restart,guide};
}

async function smoke() {
  const a = await host("alpha","11",1);
  const b = await host("beta","22",2);
  const invite = await a.admin("/friends/create",{});
  const code = invite.match(/id="invite-link"[^>]*value="([^"]+)"/)[1];
  const id = page => page.match(/name="id" value="([^"]+)"/)[1];
  const preview = await b.admin("/friends/preview",{code});
  const waiting = await b.admin("/friends/join",{id:id(preview)});
  const review = await a.admin("/friends");
  const check = page => page.match(/校验码 <b>([^<]+)<\/b>/)[1];
  assert.equal(check(waiting),check(review));
  assert.match(await a.admin("/friends/approve",{id:id(review)}),/配对成功/);
  for (const [self,peer] of [[a,"beta"],[b,"alpha"]]) {
    const policyKey = (await self.admin("/friends")).match(/name="policyKey" value="([^"]+)"/)[1];
    await self.admin("/share/policy",{peer,policyKey,episodes:"on"});
  }
  for (const [self,other,missing] of [[a,"beta",2],[b,"alpha",1]]) {
    assert.match(await self.admin("/peer-sync?peer="+other,{}),/已同步好友片单/);
    await self.restart();
    assert.match(await self.guide(),/片库差异/);
    const board = await self.admin("/");
    assert.ok(board.includes(other+"Movie"));
    assert.ok(board.includes("S01 E0"+missing));
    assert.ok(!board.includes("view=give") && board.includes("好友缺少 1 集"));
    assert.match(await self.admin("/peer-sync?peer="+other,{}),/已同步好友片单/);
  }
  console.log("Packaged plugin passed setup, manual sync, HTTPS pairing, episode comparison and restart.");
}

const timeout = setTimeout(()=>{throw Error("Bundle test timed out")},large ? 360000 : 30000);
try {
  if (large) await host("alpha","11",1);
  else await smoke();
} finally {
  await Promise.all(peers.map(close=>close()));
  rmSync(directory,{recursive:true,force:true});
  clearTimeout(timeout);
}
