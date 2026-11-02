import {build} from 'vite';
import {mkdir,writeFile} from 'node:fs/promises';
import {pathToFileURL} from 'node:url';
for (const mode of ['false','true']) {
  const result = await build({
    configFile:false,logLevel:'error',
    define:{'import.meta.env.VITE_USE_MOCK_DATA':JSON.stringify(mode),'import.meta.env.VITE_API_BASE_URL':JSON.stringify('http://localhost:8080/api/v1')},
    build:{ssr:'tests/apiChecks.ts',write:false,minify:false},
  });
  const chunk = result.output.find(c=>c.type==='chunk'&&c.isEntry);
  await mkdir('node_modules/.cache/api-checks',{recursive:true});
  const path = 'node_modules/.cache/api-checks/check-'+mode+'.mjs';
  await writeFile(path,chunk.code);
  await import(pathToFileURL(process.cwd()+'/'+path).href);
}
