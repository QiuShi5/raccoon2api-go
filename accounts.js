// Account setup, credential import and download. Credentials never enter localStorage.
function addAccount(initial='browser'){
 const root=modal('添加商汤小浣熊账号')
 const tabs=node('nav',null,'methods'),pane=node('section',null,'method')
 root.append(tabs,pane)
 let cleanup=()=>{}
 const close=()=>{cleanup();$('modal').removeEventListener('close',close)}
 $('modal').addEventListener('close',close)
 const methods={browser:'浏览器登录',qr:'微信扫码',sms:'短信登录',json:'JSON 导入'}
 function select(method){
  cleanup();$('warn').textContent='';pane.replaceChildren()
  tabs.replaceChildren(...Object.entries(methods).map(([key,title])=>btn(title,()=>select(key),key===method?'on':'')))
  if(method==='json'){cleanup=()=>{};importForm(pane);return}
  const proxy=field(pane,'登录代理','','select')
  proxy.append(new Option('自动分配',''))
  for(const p of state.proxy_slots||[])if(p.enabled)proxy.append(new Option(p.name||p.id,p.id))
  const area=node('div'),msg=node('p')
  pane.append(area,msg)
  let closed=false,session='',timerId
  const active=()=>!closed&&$('modal').open&&pane.isConnected
  cleanup=()=>{
   closed=true;clearTimeout(timerId);removeEventListener('message',onCaptcha)
   if(session)api('accounts/oauth/cancel',{session_id:session}).catch(()=>{})
  }
  const complete=async x=>{
   session=''
   if(active())$('modal').close()
   await load();notice('已保存账号 '+x.uid)
  }
  const poll=(ms)=>{
   timerId=setTimeout(async()=>{
    if(!active()||!session)return
    try{
     const x=await api(method==='qr'?'accounts/qr/poll':'accounts/oauth/poll',{session_id:session})
     if(!active())return
     if(x.status==='complete'){await complete(x);return}
     if(['expired','failed','canceled'].includes(x.status))throw Error('登录已失效或取消。')
     msg.textContent=x.status==='logging'?'已扫码，请在微信确认。':method==='qr'?'等待扫码确认…':'等待浏览器完成授权…'
     poll(ms)
    }catch(e){if(active()){msg.textContent=e.message;area.append(btn('重新登录',()=>select(method)))}}
   },ms)
  }
  async function start(){
   $('warn').textContent=''
   const x=await api(method==='qr'?'accounts/qr/start':'accounts/oauth/start',{slot_id:proxy.value})
   if(!active()){api('accounts/oauth/cancel',{session_id:x.session_id}).catch(()=>{});return}
   session=x.session_id;proxy.disabled=true
   area.replaceChildren()
   if(method==='qr'){
    const svg=window.renderQrSvg(x.scan_url,{size:218})
    area.append(new DOMParser().parseFromString(svg,'image/svg+xml').documentElement)
    area.append(node('p','用微信扫一扫，并确认将自己的账号添加到本服务。扫码页面不可用时请改用浏览器登录。'))
   }else{
    const link=node('a','打开商汤小浣熊授权页')
    link.href=x.auth_url;link.target='_blank';link.rel='noopener noreferrer'
    const bar=node('div',null,'bar')
    bar.append(link,btn('复制链接',async()=>{await navigator.clipboard.writeText(x.auth_url);msg.textContent='授权链接已复制。'}))
    area.append(bar,node('p','授权后将自动保存。若浏览器回跳到本机后无法连接，可粘贴地址栏中的完整回调链接。'))
    const input=field(area,'回调链接（可选）')
    input.type='url';input.autocomplete='off'
    area.append(btn('提交回调',async()=>{
     if(!input.value.trim())throw Error('请填写完整回调链接')
     const result=await api('accounts/oauth/callback',{session_id:session,callback_url:input.value.trim()})
     input.value='';await complete(result)
    }))
   }
   area.append(btn('取消等待',()=>select(method)))
   msg.textContent='等待登录确认…';poll((x.interval||2)*1000)
  }
  let frame,phone
  async function onCaptcha(event){
   if(!active()||session||!frame||event.source!==frame.contentWindow||event.data?.kind!=='sms-captcha'||typeof event.data.param!=='string')return
   let ok=false
   try{
    if(!/^1\d{10}$/.test(phone.value))throw Error('请先填写正确的手机号')
    msg.textContent='正在发送短信…'
    const x=await api('accounts/sms/send',{phone:phone.value,slot_id:proxy.value,captcha_param:event.data.param})
    if(!active()){api('accounts/oauth/cancel',{session_id:x.session_id}).catch(()=>{});return}
    ok=true;session=x.session_id;proxy.disabled=phone.disabled=true
    frame.hidden=true;msg.textContent='已发送验证码，5 分钟内有效。'
    const code=field(area,'短信验证码');code.inputMode='numeric';code.maxLength=6;code.autocomplete='one-time-code'
    area.append(btn('登录并保存',async()=>{
     if(!/^\d{6}$/.test(code.value))throw Error('请输入 6 位验证码')
     const result=await api('accounts/sms/login',{session_id:session,sms_code:code.value})
     code.value=''
     if(result.status==='complete')await complete(result)
    },'primary'),btn('重新开始',()=>select(method)))
   }catch(e){msg.textContent=e.message}
   finally{event.source.postMessage({kind:'sms-result',ok},'*')}
  }
  if(method==='sms'){
   phone=field(area,'中国大陆手机号（+86）');phone.type='tel';phone.maxLength=11
   const verify=btn('获取验证码',()=>{
    if(!/^1\d{10}$/.test(phone.value))throw Error('请输入 11 位手机号')
    $('warn').textContent=''
    frame=node('iframe');frame.title='图形验证';frame.setAttribute('sandbox','allow-scripts');frame.src='/captcha.html'
    addEventListener('message',onCaptcha);area.append(frame);verify.hidden=true
   },'primary')
   area.append(verify,node('small','  仅用于登录自己的账号，需手动通过图形验证。'))
  }else{
   area.append(node('p',method==='qr'?'二维码由本地生成，有效期由官方服务决定。':'在小浣熊官方页面完成登录和授权，成功后账号会保存到服务器。'),
   btn(method==='qr'?'获取微信二维码':'生成授权链接',start,'primary'))
  }
 }
 select(initial)
}

function importForm(root){
 root.append(node('p','选择 JSON 文件，或粘贴单个账号、账号数组、访问令牌或 codearts2api 备份。只导入商汤小浣熊账号。'))
 const file=field(root,'选择文件');file.type='file';file.accept='.json,application/json'
 const input=field(root,'粘贴内容','','textarea')
 input.spellcheck=false;input.autocomplete='off'
 input.placeholder='{"uid":"10001","access_token":"…","refresh_token":"…","max_concurrent":2}'
 const mode=field(root,'已有同一 UID 时','','select')
 mode.append(new Option('跳过，保留当前凭据','skip'),new Option('更新账号，覆盖文件中提供的字段','update'))
 const result=node('div')
 let rev=0
 const reset=()=>{rev++;result.replaceChildren();$('warn').textContent=''}
 file.onchange=()=>{input.value='';reset()};input.oninput=()=>{file.value='';reset()};mode.onchange=reset
 root.append(btn('预览导入',async()=>{
  reset();const current=rev
  const selected=file.files[0]
  if(selected&&selected.size>32*1024*1024)throw Error('文件超过 32 MiB，请拆分后导入')
  const text=(selected?await selected.text():input.value).trim()
  if(!text)throw Error('请选择文件或粘贴凭据')
  let data
  try{
   data=selected||/^[\[{]/.test(text)?JSON.parse(text,(key,v,context)=>{
    if(['uid','user_id'].includes(key)&&typeof v==='number'&&!Number.isSafeInteger(v)){
     if(!context?.source)throw Error('请用双引号包住长账号 ID，避免数字精度丢失')
     return context.source
    }
    return v
   }):{access_token:text}
  }catch(e){throw Error(e instanceof SyntaxError?'JSON 格式错误，请检查文件内容':e.message)}
  // Keep credentials of other providers in the browser.
  let other=0
  if(data?.format==='dsh-codearts-auth/backup'&&Array.isArray(data.accounts)){
   const keep=data.accounts.filter(a=>a?.provider==='raccoon')
   other=data.accounts.length-keep.length
   if(!keep.length)throw Error('该备份中没有小浣熊账号')
   data={...data,accounts:keep,credentials:Object.fromEntries(keep.map(a=>[a.credentialRef,data.credentials?.[a.credentialRef]]))}
  }
  if(!data||typeof data!=='object')throw Error('需要账号对象、数组或备份文件')
  const path='accounts/import?mode='+mode.value
  const x=await api(path+'&preview=1',data)
  if(rev!==current||!root.isConnected)return
  const actions={add:'新增',update:'更新',skip:'跳过'}
  const summary='新增 '+x.added+' · 更新 '+x.updated+' · 跳过 '+(x.skipped+other)
  const rows=x.accounts.map(a=>actions[a.action]+'   '+a.uid+'   '+(a.nickname||''))
  result.append(node('div',[summary,...rows].join('\n'),'summary'))
  if(x.added+x.updated)result.append(btn('确认导入并保存',async()=>{
   if(rev!==current)return
   const saved=await api(path,data)
   input.value=file.value='';$('modal').close();await load()
   notice('已保存 '+saved.imported+' 个账号，跳过 '+(saved.skipped+other)+' 个')
  },'primary'))
 },'primary'),result)
}

function exportDialog(uid){
 if(!state.accounts.length)throw Error('当前没有可导出的账号')
 const f=modal('导出账号 JSON')
 f.append(node('p','文件包含明文访问令牌和续期令牌。请妥善保管，仅在受信任的设备上使用。','caution'))
 const format=field(f,'导出格式','','select')
 format.append(new Option('Go 账号 JSON · 保留 UA、代理 ID、并发等账号配置','go'),new Option('codearts2api 备份 v1 · 账号与凭据','codearts'))
 const all=node('input');all.type='checkbox';all.className='inlineCheck'
 const label=node('label','全选');label.prepend(all);f.append(label)
 const box=node('div',null,'pick')
 const checks=state.accounts.map(a=>{
  const row=node('label',a.uid+'  '+(a.nickname||'')),check=node('input')
  check.type='checkbox';check.checked=a.uid===uid;check.value=a.uid
  row.prepend(check);box.append(row);return check
 })
 const selected=()=>checks.filter(x=>x.checked).map(x=>x.value)
 const save=btn('下载 JSON',async()=>{
  const uids=selected()
  if(!uids.length)throw Error('请先选择账号')
  if(!confirm('确定下载 '+uids.length+' 个账号的明文凭据？'))return
  const r=await fetch('/admin/accounts/export',{method:'POST',cache:'no-store',headers:{'Content-Type':'application/json','X-Raccoon-Admin':'1'},body:JSON.stringify({uids,format:format.value})})
  if(!r.ok)throw Error((await r.json()).error?.message||'导出失败')
  const href=URL.createObjectURL(await r.blob()),link=node('a')
  link.href=href;link.download='raccoon-'+format.value+'-'+Date.now()+'.json'
  f.append(link);link.click();link.remove();setTimeout(()=>URL.revokeObjectURL(href),15000)
  $('modal').close()
 },'primary')
 function update(){
  const n=selected().length;all.checked=n===checks.length;all.indeterminate=n>0&&!all.checked
  save.textContent='下载 JSON（'+n+'）';save.disabled=!n
 }
 all.onchange=()=>{for(const c of checks)c.checked=all.checked;update()}
 for(const c of checks)c.onchange=update
 f.append(box,save);update()
}
