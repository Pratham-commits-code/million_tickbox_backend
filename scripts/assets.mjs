import {access,cp,mkdir} from 'node:fs/promises'
import {resolve,basename} from 'node:path'

const source=resolve(process.env.WEB_ROOT || '../million_tickbox/build/web')
for(const file of ['index.html','main.dart.js','flutter_bootstrap.js']) await access(resolve(source,file))
await mkdir('public',{recursive:true})
await cp(source,'public',{recursive:true,filter:file=>!basename(file).startsWith('.')})
