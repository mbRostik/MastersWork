import { readFile } from 'node:fs/promises';
import { createInterface } from 'node:readline';
import { groth16 } from 'snarkjs';
const [, , command, artifactDir] = process.argv;
let key,wasm,zkey;
async function run(command,payload){
 if(['check-verifier','verify'].includes(command)){
  key ??= JSON.parse(await readFile(`${artifactDir}/verification_key.json`,'utf8'));
  if(key.protocol!=='groth16'||key.curve!=='bn128'||key.nPublic!==3) throw new Error('Expected passport circuit');
  return command==='check-verifier'||await groth16.verify(key,payload.public_signals,payload.proof_data);
 }
 if(['check-prover','prove'].includes(command)){
  wasm ??= new Uint8Array(await readFile(`${artifactDir}/reputation_js/reputation.wasm`));
  zkey ??= new Uint8Array(await readFile(`${artifactDir}/reputation.zkey`));
  return command==='check-prover'||await groth16.fullProve(payload,wasm,zkey,undefined,undefined,{singleThread:true});
 }
 throw new Error('Unknown command');
}
if(command==='worker'){
 const lines=createInterface({input:process.stdin,crlfDelay:Infinity});
 for await(const line of lines){
  try{const req=JSON.parse(line);const result=await run(req.command,req.payload);
   process.stdout.write(JSON.stringify({ok:true,result})+'\n');
  }catch{process.stdout.write(JSON.stringify({ok:false,error:'Groth16 operation failed'})+'\n');}
 }
 process.exit(0);
}else{
 try{const chunks=[];for await(const chunk of process.stdin)chunks.push(chunk);
  const raw=Buffer.concat(chunks).toString();const result=await run(command,raw?JSON.parse(raw):null);
  process.stdout.write(JSON.stringify(result),()=>process.exit(0));
 }catch{process.stderr.write('Groth16 operation failed\n',()=>process.exit(1));}
}
