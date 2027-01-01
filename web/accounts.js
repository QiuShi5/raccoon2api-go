// Account setup, credential import and download. Credentials never enter localStorage.
async function refreshAddedCredits(uids,baseMsg){
 const all=[...new Set((uids||[]).filter(Boolean))]
 if(!all.length){notice(baseMsg);return}
 if(state?.raccoon?.outbound_stopped){notice(baseMsg+'（当前已停止出站，未查询积分）');return}
 const byId=new Map((state?.accounts||[]).map(a=>[a.uid,a]))
 const targets=all.filter(id=>{const a=byId.get(id);return a&&!a.disabled&&a.hold!=='review'})
 if(!targets.length){notice(baseMsg);return}
 for(const id of targets)creditPending.add(id)
 if(tab==='accounts')render().catch(()=>{})
 notice(baseMsg+'，正在查询可用积分…')
 let res,err
 try{
  res=await api('credits/refresh',targets.length===1?{uid:targets[0]}:{uids:targets})
 }catch(e){
  err=e
 }finally{
  for(const id of targets)creditPending.delete(id)
  await load().catch(()=>{})
 }
 if(err){
  notice(baseMsg+'，积分查询失败：'+err.message,'err')
  return
 }
 const rows=Array.isArray(res?.results)?res.results:(res?.uid?[res]:[])
 if(targets.length===1){
  const row=rows[0]
  if(row?.ok!==false&&row?.data?.available_points!=null){
   notice(baseMsg+'，可用积分：'+Number(row.data.available_points).toLocaleString())
  }else{
   notice(baseMsg+'，积分查询失败：'+(row?.error||res?.error?.message||'请稍后重试'),'err')
  }
  return
 }
 const okCount=rows.filter(r=>r.ok!==false&&r.data?.available_points!=null).length
 const failCount=targets.length-okCount
 if(failCount===0)notice(baseMsg+'，已查询 '+okCount+' 个账号可用积分')
 else notice(baseMsg+'，积分查询完成：成功 '+okCount+' 个，失败 '+failCount+' 个',okCount?'ok':'err')
}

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
  let completed=false
  const complete=async x=>{
   if(completed)return
   completed=true
   session=''
   if(active())$('modal').close()
   await load()
   await refreshAddedCredits(x?.uid?[x.uid]:[],'已保存账号 '+(x?.uid||''))
  }
  const poll=(ms)=>{
   timerId=setTimeout(async()=>{
    if(!active()||!session)return
    try{
     const pollPath=method==='qr'?'accounts/qr/poll':method==='sms'?'accounts/sms/page/poll':'accounts/oauth/poll'
     const x=await api(pollPath,{session_id:session})
     if(!active())return
     if(x.status==='complete'){await complete(x);return}
     if(['expired','failed','canceled'].includes(x.status))throw Error('登录已失效或取消。')
     msg.textContent=x.status==='logging'?'已扫码，请在微信确认。':method==='qr'?'等待扫码确认…':method==='sms'?(x.status==='sent'?'验证码已发送，等待在独立页输入验证码…':'等待在独立页面完成短信登录…'):'等待浏览器完成授权…'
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
    bar.append(link,btn('复制链接',async()=>{await copyToClipboard(x.auth_url);msg.textContent='授权链接已复制。'}))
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
  let frame,phone,sending=false
  const cleanPhone=()=>String(phone?.value||'').replace(/\s+/g,'')
  const syncPhone=()=>{
   if(frame?.contentWindow)frame.contentWindow.postMessage({kind:'sms-phone',valid:/^1\d{10}$/.test(cleanPhone())},'*')
  }
  async function onCaptcha(event){
   if(event.origin!=='null'&&event.origin!==location.origin)return
   if(!active()||!frame||event.source!==frame.contentWindow)return
   const kind=event.data?.kind
   if(kind==='sms-ready'){syncPhone();return}
   if(kind==='sms-expand'){frame.classList.toggle('expanded',!!event.data.expanded);return}
   if(kind==='sms-error'){
    msg.textContent=event.data.message||'验证组件加载失败，请改用浏览器登录。'
    if(!area.querySelector('.sms-fallback')){
     const fb=btn('改用浏览器登录',()=>select('browser'),'sms-fallback')
     area.append(fb)
    }
    return
   }
   if(session||sending||kind!=='sms-captcha'||typeof event.data.param!=='string')return
   let ok=false,errMsg=''
   sending=true
   try{
    const tel=cleanPhone()
    if(!/^1\d{10}$/.test(tel))throw Error('请先填写 11 位手机号')
    $('warn').textContent=''
    msg.textContent='正在发送短信…'
    const x=await api('accounts/sms/send',{phone:tel,slot_id:proxy.value,captcha_param:event.data.param})
    if(!active()){api('accounts/oauth/cancel',{session_id:x.session_id}).catch(()=>{});return}
    ok=true;session=x.session_id;proxy.disabled=phone.disabled=true
    frame.classList.remove('expanded');frame.hidden=true;msg.textContent='已发送验证码，5 分钟内有效。'
    const code=field(area,'短信验证码');code.inputMode='numeric';code.maxLength=6;code.autocomplete='one-time-code';code.placeholder='输入 6 位短信验证码'
    const submit=btn('登录并保存',async()=>{
     const digits=code.value.trim()
     if(!/^\d{6}$/.test(digits))throw Error('请输入 6 位验证码')
     const result=await api('accounts/sms/login',{session_id:session,sms_code:digits})
     code.value=''
     if(result.status==='complete')await complete(result)
    },'primary')
    code.onkeydown=ev=>{if(ev.key==='Enter'){ev.preventDefault();submit.click()}}
    const bar=node('div',null,'bar')
    bar.append(submit,btn('重新开始',()=>select(method)))
    area.append(bar)
    code.focus()
   }catch(e){errMsg=e.message;msg.textContent=errMsg}
   finally{
    sending=false
    event.source.postMessage({kind:'sms-result',ok,message:errMsg},'*')
   }
  }
  if(method==='sms'){
   if(state?.raccoon?.outbound_stopped){
    msg.textContent='当前已停止全部出站，请先恢复出站后再使用短信登录。'
    return
   }
   const renderInlineSms=()=>{
    area.replaceChildren()
    phone=field(area,'中国大陆手机号（+86）');phone.type='tel';phone.maxLength=13;phone.placeholder='请输入 11 位手机号';phone.autocomplete='tel'
    phone.oninput=()=>{
     const digits=phone.value.replace(/\D/g,'').slice(0,11)
     if(phone.value!==digits)phone.value=digits
     syncPhone()
    }
    frame=node('iframe');frame.title='短信安全验证';frame.className='sms-captcha-frame';frame.setAttribute('sandbox','allow-scripts');frame.src='/captcha.html?embed=1'
    addEventListener('message',onCaptcha)
    area.append(frame,node('small','内嵌沙箱模式：输入手机号后点击「获取验证码」，必要时展开图形验证。'))
   }
   async function startSmsPage(){
    $('warn').textContent=''
    const x=await api('accounts/sms/page/start',{slot_id:proxy.value})
    if(!active()){api('accounts/oauth/cancel',{session_id:x.session_id}).catch(()=>{});return}
    session=x.session_id;proxy.disabled=true
    const fullUrl=new URL(x.login_url,location.origin).href
    window.open(fullUrl,'_blank','noopener,noreferrer')
    area.replaceChildren()
    const link=node('a','打开独立短信登录页','btn primary')
    link.href=fullUrl;link.target='_blank';link.rel='noopener noreferrer'
    const bar=node('div',null,'bar')
    bar.append(link,btn('复制链接',async()=>{await copyToClipboard(fullUrl);msg.textContent='登录链接已复制。'}),btn('取消等待',()=>select(method)))
    area.append(bar,node('p','已生成与管理会话隔离的独立短信登录页（10 分钟内有效）。若浏览器拦截了新标签页，请点击上方按钮打开；完成登录后本窗口将自动保存并查询可用积分。'))
    msg.textContent='等待在独立页面完成短信登录…'
    poll(2000)
   }
   area.append(node('p','推荐打开与管理会话隔离的独立短信登录页（与 dsh-providers-hub 一致，正常浏览器环境通常无感通过安全验证，无需手动拖滑块）。'))
   const bar=node('div',null,'bar')
   bar.append(btn('打开独立短信登录页',startSmsPage,'primary'),btn('改用内嵌沙箱登录',renderInlineSms))
   area.append(bar)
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
   const addedUids=Array.isArray(saved.uids)?saved.uids:(saved.uid?[saved.uid]:[])
   const baseMsg=saved.imported!=null
    ?('已保存 '+saved.imported+' 个账号，跳过 '+((saved.skipped||0)+other)+' 个')
    :('已保存账号 '+(saved.uid||''))
   await refreshAddedCredits(addedUids,baseMsg)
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
  if(r.status===401){showLogin();return}
  if(!r.ok){
   const data=await r.json().catch(()=>null)
   throw Error(data?.error?.message||data?.message||'导出失败 ('+r.status+')')
  }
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
