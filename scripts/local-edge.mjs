// Run just the WebSocket Worker in workerd. An isolated directory holds a
// fresh SQLite store, with no Cloudflare account or hosted bindings needed.
import { execFileSync, spawn } from 'node:child_process';
import { mkdtempSync, mkdirSync, writeFileSync, readFileSync, rmSync } from 'node:fs';
import { resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

const root = fileURLToPath(new URL('../', import.meta.url));
const port = Number(process.argv[2] || '8798');
if (!Number.isInteger(port) || port < 1024 || port > 65535) throw Error('Invalid port');
const conf = JSON.parse(readFileSync(resolve(root, 'wrangler.jsonc'),'utf8'));
const bindings = conf.durable_objects.bindings;
const local = resolve(root,'.wrangler');
mkdirSync(local, {recursive:true});
const dir = mkdtempSync(resolve(local,'load-edge-'));
const bin = name => resolve(root,'node_modules/.bin',name);
try {
    mkdirSync(resolve(dir,'data'));
    execFileSync(bin('esbuild'),[conf.main, '--bundle', '--format=esm', '--external:cloudflare:*',
        '--outfile='+resolve(dir,'edge.js')],{cwd:root,stdio:'inherit'});
    const namespaces = bindings.map(({class_name:n})=>
        `(className="${n}", uniqueKey="test-${n}", enableSql=true)`);
    const services = bindings.map(({class_name:n,name})=>
        `(name="${name}", durableObjectNamespace="${n}")`);
    writeFileSync(resolve(dir,'edge.capnp'),`using Workerd = import "/workerd/workerd.capnp";
const config :Workerd.Config = (
    services = [
        (name="board", worker=(
            compatibilityDate="${conf.compatibility_date}",
            modules=[(name="edge.js",esModule=embed "edge.js")],
            bindings=[${services.join(',')}],
            durableObjectNamespaces=[${namespaces.join(',')}],
            durableObjectStorage=(localDisk="state")
        )),
        (name="state", disk=(path="data", writable=true))
    ],
    sockets=[(name="http",address="127.0.0.1:${port}",http=(),service="board")]
);`);
    const worker = spawn(bin('workerd'),['serve','edge.capnp'],{cwd:dir,stdio:'inherit'});
    for (const signal of ['SIGINT','SIGTERM']) process.once(signal,()=>worker.kill(signal));
    console.log(`Local Worker at ws://127.0.0.1:${port}/ws with disposable SQLite storage`);
    process.exitCode = await new Promise((ok,fail)=>{
        worker.on('error',fail);
        worker.on('exit',code=>ok(code ?? 0));
    });
} finally {
    rmSync(dir,{recursive:true,force:true});
}
