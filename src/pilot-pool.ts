import makeWASocket, { createAuthenticationState } from '@oxidezap/baileyrs/host'
import type { HostWASocket, HostStoreCallbacks } from '@oxidezap/baileyrs/host'
import { initSync } from '@oxidezap/whatsapp-rust-bridge/host'
import { DurableObject } from 'cloudflare:workers'
import wasm from './bridge.wasm'

type Slot = 'zap1'|'zap2'|'zap3'
const slots: Slot[] = ['zap1','zap2','zap3']
const PILOT_WINDOW_MS = 30*60_000
type Env = { ADMIN_TOKEN: string; PILOT_ENABLE_ALL?: string }
type State = {state:string; qr?:string; connectedAt?:number; error?:string}
type Session = {socket?:HostWASocket; state:State; starting?:Promise<void>; retryAt:number; generation:number}
type RecordValue = Record<string,unknown>
const headers = {'cache-control':'no-store','x-content-type-options':'nosniff'}
const json=(body:unknown,status=200)=>Response.json(body,{status,headers})
const isRecord=(v:unknown):v is RecordValue=>!!v&&typeof v==='object'&&!Array.isArray(v)
const jidOk=(v:unknown):v is string=>typeof v==='string'&&/^[0-9-]{4,40}@(s\.whatsapp\.net|lid|g\.us)$/.test(v)
const idOk=(v:unknown):v is string=>typeof v==='string'&&/^[A-Za-z0-9_-]{1,100}$/.test(v)
const str=(v:unknown,max=250)=>typeof v==='string'?v.slice(0,max):undefined

export const slotStore=(storage:DurableObjectStorage,slot:Slot):HostStoreCallbacks=>{
 const prefix=(namespace:string,key:string)=>'pool:'+slot+':auth:'+namespace+':'+key
 return {
   async get(ns,key){return (await storage.get<Uint8Array>(prefix(ns,key)))??null},
   async set(ns,key,value){await storage.put(prefix(ns,key),value)},
   async delete(ns,key){await storage.delete(prefix(ns,key))},
   async setMany(ns,entries){await storage.put(Object.fromEntries(entries.map(([k,v])=>[prefix(ns,k),v])))},
   async getMany(ns,keys){const data=await storage.get<Uint8Array>(keys.map(k=>prefix(ns,k)));return keys.flatMap(k=>{const v=data.get(prefix(ns,k));return v?[[k,v] as [string,Uint8Array]]:[]})},
   async listKeys(ns,part=''){const base=prefix(ns,'');return [...(await storage.list({prefix:base+part})).keys()].map(k=>k.slice(base.length))}
 }
}
export class PilotPool extends DurableObject<Env>{
 private sessions=new Map<Slot,Session>()
 private initialized=false
 private recovering?:Promise<void>
 private key(slot:Slot,suffix:string){return 'pool:'+slot+':'+suffix}
 private enabled(slot:Slot){return slot==='zap1'||this.env.PILOT_ENABLE_ALL==='true'}
 private session(slot:Slot):Session {
  let s=this.sessions.get(slot)
  if(!s){s={state:{state:'stopped'},retryAt:0,generation:0};this.sessions.set(slot,s)}
  return s
 }
 private async schedule(){await this.ctx.storage.setAlarm(Date.now()+60_000)}
 private async recover(){
  if(this.recovering)return this.recovering
  const task=(async()=>{
   let active=false
   for(const slot of slots){
    if(!this.enabled(slot))continue
    if(await this.ctx.storage.get(this.key(slot,'desired'))===true){
      const expires=Number(await this.ctx.storage.get(this.key(slot,'expiresAt')))
      if(!expires||Date.now()>=expires){
        try{await this.pause(slot,'pilot_window_ended')}catch{active=true}
        continue
      }
      active=true
      try{await this.start(slot,false)}catch{/* retry on next alarm */}
    }
   }
   if(active)await this.schedule()
   else await this.ctx.storage.deleteAlarm()
  })()
  this.recovering=task
  try{await task}finally{if(this.recovering===task)this.recovering=undefined}
 }
 async alarm(){await this.recover()}
 private async pause(slot:Slot,state='paused'){
  const s=this.session(slot);s.generation++;await this.ctx.storage.put(this.key(slot,'desired'),false);await s.starting?.catch(()=>{});if(s.socket){try{await s.socket.end();s.socket=undefined}catch{s.state={state:'pause_pending'};await this.ctx.storage.put(this.key(slot,'desired'),true);throw Error('pause_pending')}}s.state={state}
 }
 private async start(slot:Slot,pair:boolean){
  const s=this.session(slot)
  if(s.socket||Date.now()<s.retryAt)return
  if(s.starting)return s.starting
  const generation=s.generation
  const pending=(async()=>{
   if(!this.initialized){initSync({module:wasm});this.initialized=true}
   const auth=await createAuthenticationState(slotStore(this.ctx.storage,slot))
   if(s.generation!==generation||await this.ctx.storage.get(this.key(slot,'desired'))!==true)return
   if(!pair&&!auth.creds.registered){s.state={state:'pairing_required'};return}
   const socket=makeWASocket({auth,version:[2,3000,1043857760],logger:undefined})
   s.socket=socket;s.state={state:'connecting'}
   socket.ev.on('connection.update',event=>{
    if(s.socket!==socket||s.generation!==generation)return
    if(event.qr){s.state={state:'waiting_for_qr',qr:event.qr}}
    else if(event.connection==='open'){
      s.state={state:'connected',connectedAt:Date.now()};s.retryAt=0
      this.ctx.waitUntil(this.ctx.storage.put(this.key(slot,'lastConnectedAt'),Date.now()))
    }else if(event.connection==='close'){
      s.socket=undefined
      const status=(event.lastDisconnect?.error as {output?:{statusCode?:number}}|undefined)?.output?.statusCode
      s.state={state:status===401?'logged_out':'closed'};s.retryAt=Date.now()+60_000
      if(status===401)this.ctx.waitUntil(this.ctx.storage.put(this.key(slot,'desired'),false))
    }else if(event.connection==='connecting')s.state={state:'connecting'}
   })
   const track=(event:string,handler:(data:unknown)=>Promise<void>)=>socket.ev.on(event,data=>{
    if(s.socket===socket&&s.generation===generation)this.ctx.waitUntil(handler(data).catch(()=>{s.state.error='Falha na sincronização local'}))
   })
   track('messages.upsert',async data=>{if(isRecord(data)&&Array.isArray(data.messages))await this.recordMessages(slot,data.messages)})
   track('messaging-history.set',async data=>{if(!isRecord(data))return;if(Array.isArray(data.chats))await this.recordChats(slot,data.chats);if(Array.isArray(data.messages))await this.recordMessages(slot,data.messages)})
   track('chats.upsert',async data=>{if(Array.isArray(data))await this.recordChats(slot,data)})
   track('chats.update',async data=>{if(Array.isArray(data))await this.recordChats(slot,data)})
   track('labels.edit',async data=>{if(isRecord(data)&&idOk(data.id))await this.ctx.storage.put(this.key(slot,'label:'+data.id),{id:data.id,name:str(data.name),color:data.color,deleted:data.deleted===true})})
   track('labels.association',async data=>{if(!isRecord(data)||!isRecord(data.association))return;const a=data.association;if(!jidOk(a.chatId)||!idOk(a.labelId)||a.messageId)return;const k=this.key(slot,'association:'+a.chatId+':'+a.labelId);if(data.type==='remove')await this.ctx.storage.delete(k);else if(data.type==='add')await this.ctx.storage.put(k,{jid:a.chatId,labelId:a.labelId})})
  })().catch(()=>{s.state={state:'closed',error:'Falha ao iniciar conexão'};s.retryAt=Date.now()+60_000;throw Error('connection_start_failed')})
  s.starting=pending
  try{await pending}finally{if(s.starting===pending)s.starting=undefined}
 }
 private async recordChats(slot:Slot,items:unknown[]){
  for(const item of items.slice(-200)){
   if(!isRecord(item)||!jidOk(item.id))continue
   const k=this.key(slot,'chat:'+item.id)
   await this.ctx.storage.transaction(async txn=>{
    const old=await txn.get<RecordValue>(k)??{}
    const next:RecordValue={...old,jid:item.id}
    if(typeof item.name==='string')next.name=item.name.slice(0,250)
    if(typeof item.archived==='boolean')next.archived=item.archived
    if(typeof item.unreadCount==='number')next.unreadCount=item.unreadCount
    await txn.put(k,next)
   })
  }
 }
 private async recordMessages(slot:Slot,items:unknown[]){
  for(const item of items.slice(-100)){
   if(!isRecord(item)||!isRecord(item.key)||!isRecord(item.message)||!jidOk(item.key.remoteJid)||!idOk(item.key.id))continue
   const m=item.message
   const text=str(m.conversation,8000)??(isRecord(m.extendedTextMessage)?str(m.extendedTextMessage.text,8000):undefined)
   const stamp=Number(item.messageTimestamp)
   const time=Number.isFinite(stamp)&&stamp>0?Math.floor(stamp):Math.floor(Date.now()/1000)
   const k=this.key(slot,'message:'+item.key.remoteJid+':'+String(time).padStart(13,'0')+':'+item.key.id)
   await this.ctx.storage.put(k,{id:item.key.id,jid:item.key.remoteJid,fromMe:item.key.fromMe===true,time,text,kind:text!==undefined?'text':Object.keys(m)[0]??'unknown'})
   const chatJid=item.key.remoteJid;const chatKey=this.key(slot,'chat:'+chatJid)
   await this.ctx.storage.transaction(async txn=>{const old=await txn.get<RecordValue>(chatKey)??{};await txn.put(chatKey,{...old,jid:chatJid,lastSeen:Math.max(Number(old.lastSeen)||0,time)})})
  }
 }
 private async body(req:Request):Promise<RecordValue>{
  if(Number(req.headers.get('content-length'))>1_500_000)throw Error('body_too_large')
  if(!req.body)throw Error('invalid_body')
  const reader=req.body.getReader();let length=0;const parts:Uint8Array[]=[]
  try{while(true){const {done,value}=await reader.read();if(done)break;length+=value.byteLength;if(length>1_500_000){await reader.cancel();throw Error('body_too_large')}parts.push(value)}}finally{reader.releaseLock()}
  const buffer=new Uint8Array(length);let offset=0;for(const p of parts){buffer.set(p,offset);offset+=p.byteLength}
  const value:unknown=JSON.parse(new TextDecoder().decode(buffer))
  if(!isRecord(value))throw Error('invalid_body')
  return value
 }
 private async sendOnce(slot:Slot,operationId:string,send:()=>Promise<unknown>){
  const key=this.key(slot,'operation:'+operationId)
  const prior=await this.ctx.storage.transaction(async txn=>{
   const prev=await txn.get<RecordValue>(key)
   if(!prev)await txn.put(key,{state:'pending',at:Date.now()})
   return prev
  })
  if(prior)return json(prior,prior.state==='sent'?200:409)
  try{
   const sent=await send()
   const result={state:'sent',id:isRecord(sent)&&isRecord(sent.key)?str(sent.key.id,100):undefined}
   await this.ctx.storage.put(key,result);return json(result)
  }catch{await this.ctx.storage.put(key,{state:'uncertain',at:Date.now()});return json({state:'uncertain',error:'Confira no WhatsApp antes de repetir'},502)}
 }
 async fetch(req:Request):Promise<Response>{
  if(!this.env.ADMIN_TOKEN)return json({error:'admin_token_missing'},503)
  if(req.headers.get('authorization')!=='Bearer '+this.env.ADMIN_TOKEN)return json({error:'unauthorized'},401)
  const url=new URL(req.url)
  const match=/^\/pilot\/instances\/(zap[123])\/(start|status|pause|text|audio|chats|messages|labels|label|archive)$/.exec(url.pathname)
  if(!match)return json({error:'not_found'},404)
  const slot=match[1] as Slot,action=match[2]
  if(req.method!==(['status','chats','messages','labels'].includes(action)?'GET':'POST'))return json({error:'method_not_allowed'},405)
  if(!this.enabled(slot))return json({error:'pilot_only_zap1'},423)
  const s=this.session(slot)
  try{
   if(action==='start'){const desired=await this.ctx.storage.get(this.key(slot,'desired'));const expires=Number(await this.ctx.storage.get(this.key(slot,'expiresAt')));if(desired!==true||!expires||expires<=Date.now()){if(desired===true)await this.pause(slot,'pilot_window_ended');await this.ctx.storage.put(this.key(slot,'expiresAt'),Date.now()+PILOT_WINDOW_MS)}await this.ctx.storage.put(this.key(slot,'desired'),true);await this.schedule();await this.start(slot,true);return json(s.state)}
   if(action==='status'){return json({...s.state,lastConnectedAt:await this.ctx.storage.get(this.key(slot,'lastConnectedAt'))??null,desired:await this.ctx.storage.get(this.key(slot,'desired'))===true,expiresAt:await this.ctx.storage.get(this.key(slot,'expiresAt'))??null})}
   if(action==='pause'){await this.pause(slot);await this.recover();return json(s.state)}
   if(action==='chats'||action==='labels'||action==='messages'){
    const jid=url.searchParams.get('jid')
    if(action==='messages'&&!jidOk(jid))return json({error:'invalid_jid'},400)
    const prefix=this.key(slot,action==='chats'?'chat:':action==='labels'?'label:':'message:'+jid+':')
    const limit=Math.floor(Math.max(1,Math.min(100,Number(url.searchParams.get('limit'))||50)))
    const before=url.searchParams.get('before')
    const result=await this.ctx.storage.list({prefix,limit,reverse:true,...(before&&before.startsWith(prefix)?{end:before}:{})})
    return json({items:[...result.values()],next:result.size===limit?[...result.keys()].at(-1):null,scope:'synced_local_data'})
   }
   const socket=s.socket
   if(!socket||s.state.state!=='connected')return json({error:'not_connected'},409)
   let data:RecordValue
   try{data=await this.body(req)}catch{return json({error:'invalid_or_oversize_body'},400)}
   if(!jidOk(data.jid))return json({error:'invalid_jid'},400)
   const jid=data.jid
   if(action==='archive'){if(typeof data.archived!=='boolean')return json({error:'invalid_archived'},400);await socket.archiveChat(jid,data.archived);return json({state:'submitted'})}
   if(action==='label'){if(!idOk(data.labelId)||!['add','remove'].includes(String(data.action)))return json({error:'invalid_label'},400);if(data.action==='add')await socket.addChatLabel(jid,data.labelId);else await socket.removeChatLabel(jid,data.labelId);return json({state:'submitted'})}
   if(!idOk(data.operationId))return json({error:'operation_id_required'},400)
   if(action==='text'){if(typeof data.text!=='string'||!data.text.trim()||data.text.length>8000)return json({error:'invalid_text'},400);const text=data.text;return this.sendOnce(slot,data.operationId,()=>socket.sendMessage(jid,{text}))}
   if(action==='audio'){
    if(typeof data.base64!=='string'||data.base64.length>1_400_000||!/^([A-Za-z0-9+/]{4})*([A-Za-z0-9+/]{2}==|[A-Za-z0-9+/]{3}=)?$/.test(data.base64)||!['audio/ogg; codecs=opus','audio/mpeg','audio/mp4'].includes(String(data.mimetype)))return json({error:'invalid_audio'},400)
    const audio=Uint8Array.from(atob(data.base64),x=>x.charCodeAt(0))
    if(!audio.length)return json({error:'empty_audio'},400)
    const mimetype=String(data.mimetype),ptt=data.ptt===true
    if(ptt&&mimetype!=='audio/ogg; codecs=opus')return json({error:'ptt_requires_opus'},400)
    return this.sendOnce(slot,data.operationId,()=>socket.sendMessage(jid,{audio,mimetype,ptt} as Parameters<HostWASocket['sendMessage']>[1]))
   }
   return json({error:'not_found'},404)
  }catch{return json({error:'operation_failed'},502)}
 }
}
