//! Protocol tests against a scripted app-server and the production controller.
use super::{
    admission::codex_read_only030,
    steer::{PendingSteer030, SteerContext030},
    AdapterSink030, CodexExecutor030,
};
use crate::{
    agsdl_host_action_approval030::CommandApprovals030,
    agsdl_host_codex::{profile, protocol::Client},
    host::HostContext,
    persistence::{failure, flow030::FlowEffectKind030, Result as HostResult},
    process::ContainedBackgroundProcess,
};
use futures::future::BoxFuture;
use serde_json::{json, Value};
use std::{
    collections::BTreeMap,
    path::Path,
    process::Stdio,
    sync::{Arc, Mutex as StdMutex},
};
use tokio_util::sync::CancellationToken;

#[cfg(all(target_os = "linux", target_arch = "aarch64"))]
mod offline;
mod physical;
#[cfg(unix)]
mod process;
mod results;
mod steer;

use results::{controller_receipt, test_contract};

pub(in crate::engine) const SERVER: &str = r#"
import json,sys,subprocess,os,base64,time
settings=json.loads(sys.argv[1]); bootstrap=sys.argv[2]; mode=sys.argv[3]
for flag in globals().get('native_flags', []):
 if flag.startswith('mcp_servers='):
  settings['mcp_servers']=json.loads(flag.split('=',1)[1].replace('=',':'))
count=0
interrupt_plan=None
thread='thread'
external_auth='-auth' in mode
auth_refreshed=False
def rotate_auth():
 source=sys.argv[5]
 record=json.load(open(source))
 payload=base64.urlsafe_b64encode(json.dumps({'exp':18446744073709551615,'generation':'rotated','email':'synthetic@example.invalid'}).encode()).decode().rstrip('=')
 record['tokens']['access_token']='e30.'+payload+'.synthetic'
 with open(source+'.next','w') as f: json.dump(record,f)
 os.chmod(source+'.next',0o600); os.replace(source+'.next',source)
 print(json.dumps({'id':'refresh','method':'account/chatgptAuthTokens/refresh','params':{'reason':'unauthorized','previousAccountId':'foreign' if mode=='approval-auth-foreign' else 'synthetic-account'}}),flush=True)
if mode=='continuity':
 trace=sys.argv[4]
 statefile=trace+'.threads'
 with open(trace+'.script') as f: work_script=json.load(f)
 saved_instructions=json.load(open(statefile+'.instructions')) if os.path.exists(statefile+'.instructions') else {}
for line in sys.stdin:
 m=json.loads(line); method=m.get('method'); p=m.get('params',{}); i=m.get('id')
 if i is None: continue
 if mode == 'stall-' + str(method):
  open(sys.argv[4],'w').write(str(os.getpid()))
  continue
 if method is None and external_auth and i=='refresh':
  credential=json.load(open(sys.argv[5]))['tokens']
  assert m['result']=={'accessToken':credential['access_token'],'chatgptAccountId':credential['account_id']}
  auth_refreshed=True
  continue
 if method is None and mode.startswith('approval-'):
  assert i=='native-approval'
  if m['result']['decision']=='accept': open(sys.argv[4],'w').write('after')
  print(json.dumps({'method':'item/completed','params':{'threadId':thread,'turnId':'turn1','item':{'id':'final','type':'agentMessage','phase':'final_answer','text':json.dumps({'text':'Completed','submissionJson':json.dumps({'results':{'summary':'Done'},'choice':'approve'})})}}}),flush=True)
  print(json.dumps({'method':'turn/completed','params':{'threadId':thread,'turn':{'id':'turn1','status':'completed'}}}),flush=True)
  if mode=='approval-rpc-before-response':
   print(json.dumps({'id':pending_steer_id,'result':{'turnId':'turn1'}}),flush=True)
  continue
 if mode=='continuity':
  with open(trace,'a') as f: f.write(json.dumps(m)+'\n')
  if method is None and i=='native-approval':
   if m['result']['decision']=='accept': open(pending_file,'w').write('after')
   print(json.dumps({'method':'item/completed','params':{'threadId':thread,'turnId':pending_turn,'item':{'id':'final','type':'agentMessage','phase':'final_answer','text':json.dumps(pending_envelope)}}}),flush=True)
   print(json.dumps({'method':'turn/completed','params':{'threadId':thread,'turn':{'id':pending_turn,'status':'completed'}}}),flush=True)
   continue
 if method=='initialize': result={}
 elif method=='config/read': result={'layers':[{'name':{'type':'sessionFlags'},'config':settings}],'config':settings}
 elif method=='skills/list': result={'data':[{'cwd':bootstrap,'skills':[],'errors':[]}]}
 elif method=='command/exec': result={'exitCode':0}
 elif method=='account/login/start' and external_auth:
  credential=json.load(open(sys.argv[5]))['tokens']
  assert p=={'type':'chatgptAuthTokens','accessToken':credential['access_token'],'chatgptAccountId':credential['account_id']}
  result={'type':'chatgptAuthTokens'}
 elif method=='account/read':
  if auth_refreshed:
   open(sys.argv[5]+'.attested','w').write('yes')
   if mode in ('cancel-auth','approval-auth-stalled'): continue
   if mode=='approval-auth-slow': time.sleep(2.5)
  email='other@example.invalid' if mode=='private-user-changed' else None if mode=='private-user-missing' else 'synthetic@example.invalid'
  result={'account':{'type':'chatgpt','email':email},'workspaceRouting':{'chatgptAccountId':'different-account' if mode=='private-account-changed' else 'synthetic-account','backendOrigin':'https://different.invalid' if mode=='private-routing-changed' else 'https://chatgpt.com','accountRoutingOverride':'NO_CONSTRAINT'}}
 elif method=='accountSession/list':
  result={'activeSessionId':None,'sessions':[]}
 elif method in ('thread/start','thread/resume'):
  assert not mode.startswith('private-'), 'thread request before account attestation'
  assert p['cwd']==bootstrap
  assert p['runtimeWorkspaceRoots']==list(settings['permissions']['macro-agsdl']['workspace_roots'])
  if mode=='continuity':
   state=json.load(open(statefile)) if os.path.exists(statefile) else {}
   if method=='thread/start':
    thread='thread-'+str(len(state)+1)
    state[thread]=[]
    saved_instructions[thread]=p['developerInstructions']
   else:
    thread=p['threadId']
    assert thread in state
   # A resume keeps the saved developer history, as Codex 0.167 does.
   current_instructions=saved_instructions[thread]
   with open(statefile+'.instructions','w') as f: json.dump(saved_instructions,f)
   with open(statefile,'w') as f: json.dump(state,f)
  result={'thread':{'id':thread},'model':'fixture','approvalPolicy':p['approvalPolicy'],'approvalsReviewer':p.get('approvalsReviewer','user'),'activePermissionProfile':{'id':'macro-agsdl'},'cwd':bootstrap,'runtimeWorkspaceRoots':p['runtimeWorkspaceRoots'],'instructionSources':[]}
  if mode=='switched-model': result['model']='different'
  if mode=='switched-thread': result['thread']['id']='different'
 elif method=='thread/inject_items':
  if mode=='inject_error':
   print(json.dumps({'id':i,'error':{'code':-1,'message':'unsupported'}}),flush=True); continue
  assert mode=='continuity' and p['threadId']==thread
  item=p['items'][0]
  assert len(p['items'])==1 and item['type']=='message' and item['role']=='developer'
  current_instructions=item['content'][0]['text']
  saved_instructions[thread]=current_instructions
  with open(statefile+'.instructions','w') as f: json.dump(saved_instructions,f)
  result={}
 elif method=='turn/interrupt':
  open(sys.argv[4]+'.interrupted','w').write('yes')
  if mode=='continuity':
   if interrupt_plan is not None:
    print(json.dumps(interrupt_plan),flush=True)
    interrupt_plan=None
   print(json.dumps({'method':'turn/completed','params':{'threadId':thread,'turn':{'id':p['turnId'],'status':'interrupted'}}}),flush=True)
  if mode=='steer-stop-040':
   print(json.dumps({'id':pending_steer_id,'result':{'turnId':'turn1'}}),flush=True)
   print(json.dumps({'method':'item/completed','params':{'threadId':thread,'turnId':'turn1','item':{'type':'userMessage','clientId':'steer-test'}}}),flush=True)
  result={}
 elif method=='turn/steer':
  turn_id='turn'+str(count)
  if mode=='continuity':
   assert p['expectedTurnId']==turn_id and p['threadId']==thread
   print(json.dumps({'id':i,'result':{'turnId':turn_id}}),flush=True)
   print(json.dumps({'method':'item/completed','params':{'threadId':thread,'turnId':turn_id,'item':{'type':'userMessage','clientId':p['clientUserMessageId']}}}),flush=True)
   print(json.dumps({'method':'item/completed','params':{'threadId':thread,'turnId':turn_id,'item':{'id':'final','type':'agentMessage','phase':'final_answer','text':json.dumps(pending_envelope)}}}),flush=True)
   print(json.dumps({'method':'turn/completed','params':{'threadId':thread,'turn':{'id':turn_id,'status':'completed'}}}),flush=True)
   continue
  expected_message='steer-followup' if mode=='steer-correction-040' and count==2 else 'steer-test'
  assert p['expectedTurnId']==turn_id and p['clientUserMessageId']==expected_message
  assert 'host' in p['input'][0]['text'] and 'Update the changelog' in p['input'][0]['text']
  if mode=='steer-stop-040':
   pending_steer_id=i
   open(sys.argv[4],'w').write('sent')
   continue
  if mode.startswith('approval-rpc-'):
   pending_steer_id=i
   f=sys.argv[4]
   params={'threadId':thread,'turnId':'turn1','kind':'command','environmentId':'local','itemId':'native-command','command':'synthetic command','cwd':bootstrap,'additionalPermissions':{'network':None,'fileSystem':{'read':None,'write':[f],'entries':[{'path':{'type':'path','path':f},'access':'write'}]}}}
   print(json.dumps({'id':'native-approval','method':'item/commandExecution/requestApproval','params':params}),flush=True)
   if mode=='approval-rpc-after-response':
    print(json.dumps({'id':i,'result':{'turnId':'turn1'}}),flush=True)
   print(json.dumps({'method':'item/completed','params':{'threadId':thread,'turnId':'turn1','item':{'id':'received','type':'userMessage','clientId':p['clientUserMessageId']}}}),flush=True)
   continue
  response={'id':i,'result':{} if mode.startswith('steer-malformed') else {'turnId':turn_id}}
  if mode == 'steer-ambiguous-error-040':
   response={'id':i,'error':{'code':-1,'message':'Could not establish whether there is no active turn'}}
  if mode == 'steer-null-error-040':
   response={'id':i,'error':None}
  if mode == 'steer-invalid-params-040':
   response={'id':i,'error':{'code':-32602,'message':'Invalid params'}}
  print(json.dumps(response),flush=True)
  print(json.dumps({'method':'item/completed','params':{'threadId':'thread','turnId':turn_id,'item':{'id':'comment'+str(count),'type':'agentMessage','phase':'commentary','text':'Working'}}}),flush=True)
  if mode == 'steer-obsolete-040':
   print(json.dumps({'id':i-1,'result':{'turn':{'id':turn_id}}}),flush=True)
  if mode == 'steer-incomplete-item-040':
   print(json.dumps({'method':'item/completed','params':{'threadId':thread,'item':{'type':'userMessage','clientId':p['clientUserMessageId']}}}),flush=True)
  if mode == 'steer':
   print(json.dumps({'method':'item/completed','params':{'threadId':'thread','turnId':turn_id,'item':{'id':'received','type':'userMessage','clientId':p['clientUserMessageId']}}}),flush=True)
  print(json.dumps({'method':'item/completed','params':{'threadId':'thread','turnId':turn_id,'item':{'id':'final'+str(count),'type':'agentMessage','phase':'final_answer','text':json.dumps({'text':'Updated changelog','submissionJson':json.dumps({'results':{'summary':'Updated'},'choice':'bad' if mode=='steer-correction-040' and count==1 else 'approve'})})}}}),flush=True)
  status = 'failed' if mode == 'steer-failed-040' else 'completed'
  print(json.dumps({'method':'turn/completed','params':{'threadId':'thread','turn':{'id':turn_id,'status':status}}}),flush=True)
  # The stream order ensures the receipt is handled after turn completion.
  if mode in ('steer-late-040','steer-failed-040','steer-obsolete-040','steer-correction-040','steer-malformed-receipt-040','steer-incomplete-item-040','steer-ambiguous-error-040','steer-null-error-040'):
   print(json.dumps({'method':'item/completed','params':{'threadId':'thread','turnId':turn_id,'item':{'id':'received','type':'userMessage','clientId':p['clientUserMessageId']}}}),flush=True)
  continue
 elif method=='turn/start':
  count+=1
  if mode.startswith('cancel'):
   child=subprocess.Popen(['sleep','60'],start_new_session=True)
   open(sys.argv[4],'w').write(str(child.pid))
  if mode=='error':
   print(json.dumps({'id':i,'error':{'code':-1,'message':'failed'}}),flush=True); continue
  assert p['threadId']==thread and p['outputSchema']['required']==['text','submissionJson']
  if mode=='continuity':
   state=json.load(open(statefile))
   state[thread].append(p['input'][0]['text'])
   with open(statefile,'w') as f: json.dump(state,f)
   index=sum(len(turns) for turns in state.values())-1
   envelope=work_script[index]
   if envelope is not None:
    choice=json.loads(envelope['submissionJson']).get('choice')
    if choice is not None:
     requirements=json.loads(current_instructions.split('These requirements describe what to produce, not an object to copy: ')[-1].split('. The host validates')[0])
     assert choice in requirements['choices'], 'current work requirements were not delivered'
   result={'turn':{'id':'turn'+str(count)}}
   print(json.dumps({'id':i,'result':result}),flush=True)
   if envelope is None: continue
   if '_retry' in envelope:
    retry=envelope.pop('_retry')
    print(json.dumps({'method':'error','params':{'threadId':thread,'turnId':'other' if retry=='foreign' else result['turn']['id'],'willRetry':retry!='terminal','error':{'message':'fixture'}}}),flush=True)
   if '_mcp' in envelope:
    import http.client, urllib.request
    servers=settings.get('mcp_servers', {})
    mcp=envelope.pop('_mcp')
    assert sorted(servers)==sorted(mcp)
    for name, checks in mcp.items():
     config=servers[name]
     assert config['enabled_tools']==checks['tools']
     def rpc(method, params):
      req=urllib.request.Request(config['url'], json.dumps({'jsonrpc':'2.0','method':method,'params':params,'id':1}).encode(), {'Authorization':'Bearer '+os.environ[config['bearer_token_env_var']],'Content-Type':'application/json'})
      return json.load(urllib.request.urlopen(req, timeout=12))['result']
     assert rpc('initialize', {'protocolVersion':'2025-03-26'})['protocolVersion']=='2025-03-26'
     assert [tool['name'] for tool in rpc('tools/list', {})['tools']]==checks['tools']
     if checks.get('cancelQuestion'):
      # Keep the original POST open throughout cancellation. The control
      # notification travels on another connection to the same bridge.
      import urllib.parse
      url=urllib.parse.urlsplit(config['url'])
      headers={'Authorization':'Bearer '+os.environ[config['bearer_token_env_var']],'Content-Type':'application/json'}
      call=http.client.HTTPConnection(url.hostname,url.port,timeout=12)
      call.request('POST',url.path,json.dumps({'jsonrpc':'2.0','id':7,'method':'tools/call','params':{'name':'ask-day','arguments':{}}}),headers)
      while not os.path.exists(trace+'.cancel'): time.sleep(.01)
      def cancel(request_id, endpoint=config['url'], auth=headers):
       notification={'jsonrpc':'2.0','method':'notifications/cancelled','params':{'requestId':request_id}}
       with urllib.request.urlopen(urllib.request.Request(endpoint,json.dumps(notification).encode(),auth),timeout=5) as response:
        assert response.status==202
      scenario=checks['cancelQuestion']
      if scenario=='bad-token':
       try:
        cancel(7,auth={**headers,'Authorization':'Bearer invalid-test-token'})
       except urllib.error.HTTPError as error:
        assert error.code==401
       else:
        raise AssertionError('unauthenticated cancellation was accepted')
      elif scenario=='wrong-server':
       cancel(7,endpoint=servers['second']['url'])
      elif scenario=='wrong-type':
       cancel('7')
      else:
       cancel(7)
      open(trace+'.notified','w').close()
      if scenario=='matching':
       # Leave the POST open and the turn running.
       break
      response=call.getresponse()
      assert response.status==200
      assert not json.load(response)['result'].get('isError')
      call.close()
     for tool, expected in checks['calls'].items():
      result=rpc('tools/call', {'name':tool,'arguments':{'value':9007199254740993}})
      if expected is None: assert result['isError']
      else: assert result['structuredContent']=={'checked':expected,'value':9007199254740993}
     if checks.get('budgetExpired'):
      assert result['content'][0]['text'].startswith('MCP_TERMINATION_UNCERTAIN:')
      try:
       rpc('ping', {})
      except urllib.error.HTTPError as error:
       assert error.code==503
      except urllib.error.URLError as error:
       assert isinstance(error.reason, (ConnectionRefusedError, ConnectionResetError))
      except (ConnectionResetError, http.client.RemoteDisconnected):
       # Shutdown can close a connection accepted just before the listener stops.
       pass
      else:
       raise AssertionError('MCP admission remained open after budget expiry')
      # Model a peer that is too busy to read its stdin during the interrupt grace.
      import threading
      threading.Event().wait()
   if envelope.pop('_waitForSteer', False):
    pending_envelope=envelope
    continue
   if '_plan' in envelope:
    native_plan=envelope.pop('_plan')
    plan={'method':'turn/plan/updated','params':{'threadId':thread if native_plan!='foreign' else 'another-thread','turnId':'turn'+str(count),'plan':[{'step':'Inspect, then perform the requested work','status':'inProgress'}]}}
    if native_plan=='interrupt': interrupt_plan=plan
    else: print(json.dumps(plan),flush=True)
   if '_usage' in envelope:
    counters=envelope.pop('_usage')
    for tid in ('another-thread', thread, thread):
     print(json.dumps({'method':'thread/tokenUsage/updated','params':{'threadId':tid,'turnId':'turn'+str(count),'tokenUsage':{'total':counters}}}),flush=True)
   if '_approval' in envelope:
    native=envelope.pop('_approval')
    pending_envelope=envelope; pending_turn='turn'+str(count)
    native['params']['threadId']=thread; native['params']['turnId']=pending_turn
    pending_file=native['params']['additionalPermissions']['fileSystem']['write'][0]
    print(json.dumps(native),flush=True)
    continue
   print(json.dumps({'method':'item/completed','params':{'threadId':thread,'turnId':'turn'+str(count),'item':{'id':'item'+str(count),'type':'agentMessage','phase':'final_answer','text':json.dumps(envelope)}}}),flush=True)
   print(json.dumps({'method':'turn/completed','params':{'threadId':thread,'turn':{'id':'turn'+str(count),'status':'completed'}}}),flush=True)
   continue
  assert p['additionalContext']['resource_0']['kind']=='untrusted'
  if count>1: assert 'rejected' in p['input'][0]['text']
  result={'turn':{'id':'turn'+str(count)}}
 else: raise Exception(method)
 print(json.dumps({'id':i,'result':result}),flush=True)
 if method=='thread/start' and mode=='stall-turn-write':
  open(sys.argv[4],'w').write(str(os.getpid()))
  time.sleep(60)
 if method=='turn/start' and mode.startswith('approval-'):
  if mode.startswith('approval-rpc-'):
   open(sys.argv[4]+'.started','w').write('yes')
   continue
  f=sys.argv[4]
  params={'threadId':thread,'turnId':'turn1','kind':'command','environmentId':'local','itemId':'native-command','command':'synthetic command' if mode!='approval-missing' else None,'cwd':bootstrap,'additionalPermissions':{'network':None,'fileSystem':{'read':None,'write':[f],'entries':[{'path':{'type':'path','path':f},'access':'write'}]}}}
  print(json.dumps({'id':'native-approval','method':'item/commandExecution/requestApproval','params':params}),flush=True)
  if external_auth:
   # Sending the request does not mean the approval handler is waiting yet.
   deadline=time.monotonic()+5
   while not os.path.exists(sys.argv[5]+'.waiting'):
    if time.monotonic()>=deadline: raise TimeoutError('approval handler did not start')
    time.sleep(0.005)
   rotate_auth()
  continue
 if method=='turn/start' and mode=='cancel-auth': rotate_auth()
 if method=='turn/start' and mode.startswith('diagnostic-'):
  info='sandboxError' if mode!='diagnostic-unknown' else 'SYNTHETIC_NATIVE_SECRET'
  error={'message':'SYNTHETIC_NATIVE_SECRET','codexErrorInfo':info,'additionalDetails':'SYNTHETIC_NATIVE_SECRET'}
  print(json.dumps({'method':'error','params':{'threadId':thread,'turnId':'foreign' if mode=='diagnostic-foreign' else 'turn1','willRetry':mode=='diagnostic-retry','error':error}}),flush=True)
  if mode!='diagnostic-retry':
   print(json.dumps({'method':'turn/completed','params':{'threadId':thread,'turn':{'id':'turn1','status':'failed','error':error}}}),flush=True)
   continue
 if method=='turn/start' and mode.startswith('steer'):
  open(sys.argv[4]+'.active-'+str(count),'w').close()
  print(json.dumps({'method':'item/completed','params':{'threadId':'thread','turnId':'turn'+str(count),'item':{'id':'early'+str(count),'type':'agentMessage','phase':'commentary','text':'Starting'}}}),flush=True)
  if mode in ('steer-content-040','steer-oversized-040'):
   while not os.path.isfile(sys.argv[4]): time.sleep(0.005)
   text=json.dumps({'text':'Done','submissionJson':json.dumps({'results':{'summary':'Done'},'choice':'approve'})})
   print(json.dumps({'method':'item/completed','params':{'threadId':thread,'turnId':'turn1','item':{'id':'final','type':'agentMessage','phase':'final_answer','text':text}}}),flush=True)
   print(json.dumps({'method':'turn/completed','params':{'threadId':thread,'turn':{'id':'turn1','status':'completed'}}}),flush=True)
 if method=='turn/start' and not mode.startswith('cancel') and not mode.startswith('steer'):
  if mode.startswith('deferred-text-'):
   count_limit, chunk = (1001, 'Progress') if mode=='deferred-text-items' else (5, 'x'*900000)
   for index in range(count_limit):
    print(json.dumps({'method':'item/completed','params':{'threadId':thread,'turnId':'turn'+str(count),'item':{'id':'comment'+str(index),'type':'agentMessage','phase':'commentary','text':chunk}}}),flush=True)
  if mode in ('answer','silent'):
   print(json.dumps({'method':'item/completed','params':{'threadId':thread,'turnId':'turn'+str(count),'item':{'id':'progress'+str(count),'type':'agentMessage','phase':'commentary','text':'Working'}}}),flush=True)
  choice='bad' if mode in ('correct','exhausted','answer','silent') and count==1 else 'approve'
  submission={'version':'macro-agsdl-agent-work/030','agentJson':'{}'} if mode=='internal_contract' and count==1 else {'results':{'summary':'Done'},'choice':choice}
  answer=('Rejected' if count==1 else ('Accepted' if mode=='answer' else '')) if mode in ('answer','silent') else 'hello'
  text='{}' if mode=='invalid_envelope' and count==1 else json.dumps({'text':answer,'submissionJson':json.dumps(submission)})
  item={'id':'item'+str(count),'type':'agentMessage','phase':'final_answer','text':text}
  if mode=='missing-phase': del item['phase']
  if mode=='partial-answer': item['phase']='partial_answer'
  print(json.dumps({'method':'item/completed','params':{'threadId':'thread','turnId':'turn'+str(count),'item':item}}),flush=True)
  print(json.dumps({'method':'turn/completed','params':{'threadId':'thread','turn':{'id':'turn'+str(count),'status':'completed'}}}),flush=True)
"#;

fn auth_inputs(config: HostContext, root: &Path, enabled: bool) -> (HostContext, Value) {
    let config = if enabled {
        let source = root.join("ordinary.json");
        crate::agsdl_host_codex::auth::fixture_file(
            &source,
            "synthetic-account",
            u64::MAX,
            "initial",
        );
        config.with_codex_auth_file(source)
    } else {
        config
    };
    (config, frozen_account("fixture", &fixture_account_digest()))
}

pub(in crate::engine) fn fixture_account_digest() -> String {
    use crate::agsdl_host_codex::protocol::ACCOUNT_DIGEST_PREFIX;
    use sha2::{Digest, Sha256};
    format!(
        "{ACCOUNT_DIGEST_PREFIX}{:x}",
        Sha256::digest(
            serde_json::to_vec(&(
                "email",
                "synthetic@example.invalid",
                "synthetic-account",
                "https://chatgpt.com",
                "NO_CONSTRAINT",
            ))
            .unwrap()
        )
    )
}

fn frozen_account(profile: &str, digest: &str) -> Value {
    json!({"evidenceJson":json!({"accountDigest":digest,"profileDigest":profile,"version":"0.167.0"}).to_string()})
}

#[cfg(unix)]
#[tokio::test]
async fn private_codex_rejects_changed_account_and_routing() {
    for mode in ["private-account-changed", "private-routing-changed"] {
        let (result, seen) = fake_session(mode, true).await;
        assert_eq!(result.unwrap_err().code, "CODEX_ACCOUNT_UNQUALIFIED");
        assert!(seen.is_empty());
    }
}

#[tokio::test]
async fn codex_refuses_cross_instance_reuse_or_a_changed_model_or_thread() {
    for mode in ["reused-thread", "switched-thread", "switched-model"] {
        let (result, seen) = fake_session(mode, true).await;
        assert_eq!(result.unwrap_err().code, "CORRELATION", "{mode}");
        assert!(seen.is_empty(), "{mode}");
    }
}

#[cfg(unix)]
#[tokio::test]
async fn private_codex_refuses_resume_without_the_captured_user() {
    for mode in ["private-user-changed", "private-user-missing"] {
        let (result, seen) = fake_session(mode, true).await;
        assert_eq!(
            result.unwrap_err().code,
            "CODEX_ACCOUNT_UNQUALIFIED",
            "{mode}"
        );
        assert!(seen.is_empty(), "{mode}");
    }
}

#[cfg(unix)]
#[tokio::test]
async fn private_codex_requires_recapture_before_start_or_resume_with_legacy_digest() {
    for mode in [
        "private-legacy-start",
        "private-legacy-resume",
        "private-legacy-email-start",
        "private-legacy-email-resume",
    ] {
        let (result, seen) = fake_session(mode, true).await;
        let error = result.unwrap_err();
        assert_eq!(error.code, "CODEX_ACCOUNT_UNQUALIFIED", "{mode}");
        assert!(
            error
                .message
                .contains("Capture native Codex account evidence again"),
            "{mode}: {error:?}"
        );
        assert!(seen.is_empty(), "{mode}");
    }
}

#[cfg(unix)]
#[tokio::test]
async fn codex_bounds_deferred_text_by_items_and_bytes() {
    for mode in ["deferred-text-items", "deferred-text-bytes"] {
        let (result, seen) = fake_session(mode, true).await;
        assert_eq!(result.unwrap_err().code, "NATIVE_UNCERTAIN");
        assert!(seen.is_empty());
    }
}

/// Real app-server adapter and controller ending a work with an observed join.
pub(crate) async fn completed_work_fixture(mode: &str) -> (String, String) {
    use crate::persistence::{flow030::WorkResult030, flow_work_protocol030::terminal_result030};
    let (result, mut events) = fake_session(mode, true).await;
    result.unwrap();
    events.push(json!({"kind":"physicalEnded","providerEnded":true,"effectsEnded":true}));
    let receipt = controller_receipt(test_contract(json!(["approve"]), 2), events).await;
    let Some(WorkResult030::Completed { output_json, .. }) =
        terminal_result030(&receipt.receipt_json).unwrap()
    else {
        panic!("scripted Codex answer was not accepted")
    };
    (receipt.state_json, output_json)
}

async fn fake_session(mode: &str, read_only: bool) -> (HostResult<()>, Vec<Value>) {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().canonicalize().unwrap();
    let workspace = root.join("workspace");
    let bootstrap = root.join("bootstrap");
    std::fs::create_dir(&workspace).unwrap();
    std::fs::create_dir(&bootstrap).unwrap();
    let profile = profile::Profile {
        mcp: None,
        runtime: None,
        executable: root.join("bin/codex"),
        directory: root.join("profile"),
        home: root.join("profile/home"),
        bootstrap: bootstrap.clone(),
        digest: "fixture".into(),
    };
    let source = root.join("ordinary.json");
    let settings = profile
        .settings_with_auth(
            &workspace,
            read_only,
            mode.contains("-auth").then_some(&source),
        )
        .unwrap();
    assert_eq!(
        settings["permissions"]["macro-agsdl"]["filesystem"][workspace.to_str().unwrap()],
        if read_only { "read" } else { "write" }
    );
    let mut child = crate::process::background_tokio_command("python3")
        .arg("-u")
        .arg("-c")
        .arg(SERVER)
        .arg(settings.to_string())
        .arg(&bootstrap)
        .arg(mode)
        .arg(workspace.join("sentinel"))
        .arg(root.join("ordinary.json"))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut client = Client::new(child.stdin.take().unwrap(), child.stdout.take().unwrap());
    let config = std::future::ready(Ok::<_, std::io::Error>(crate::test_context::context(
        root.join("config"),
    )))
    .await
    .unwrap();
    let (config, mut frozen) = auth_inputs(config, &root, mode.contains("-auth"));
    if mode == "approval-auth-profile" {
        frozen["evidenceJson"] =
            json!(json!({"version":"0.167.0","profileDigest":"different-binary"}).to_string());
    }
    let executor = CodexExecutor030::new(config);
    if mode.starts_with("private-legacy-") {
        let legacy = if mode.starts_with("private-legacy-email-") {
            "sha256:chatgpt-user-v1:e9fcecd901533f38aa80c73da1e69d05f1f1638b2a68dc0f8263eb3e192a2f73"
        } else {
            "sha256:e9fcecd901533f38aa80c73da1e69d05f1f1638b2a68dc0f8263eb3e192a2f73"
        };
        frozen = frozen_account("fixture", legacy);
    }
    if mode == "reused-thread" {
        executor
            .threads
            .lock()
            .await
            .insert(("run".into(), "another-instance".into()), "thread".into());
    }
    if matches!(
        mode,
        "inject_error"
            | "switched-thread"
            | "switched-model"
            | "private-routing-changed"
            | "private-user-changed"
            | "private-user-missing"
            | "private-legacy-resume"
            | "private-legacy-email-resume"
    ) {
        executor
            .threads
            .lock()
            .await
            .insert(("run".into(), "instance".into()), "thread".into());
    }
    let seen = Arc::new(StdMutex::new(Vec::new()));
    let observed = seen.clone();
    let contract = test_contract(json!(["approve"]), if mode == "exhausted" { 0 } else { 2 });
    let overflowing = mode.starts_with("deferred-text-");
    let sink: AdapterSink030 = Arc::new(move |event, _| {
        observed.lock().unwrap().push(event.clone());
        let events = observed.lock().unwrap().clone();
        let contract = contract.clone();
        Box::pin(async move {
            if overflowing {
                return Err(failure(
                    "TEST_UNEXPECTED_EVENT",
                    "",
                    "An over-budget event reached the sink",
                ));
            }
            Ok(controller_receipt(contract, events).await)
        })
    });
    let mut rpc_steer = None;
    let mut approval_context = None;
    let mut approval_owner = None;
    let approval_calls = Arc::new(StdMutex::new(Vec::new()));
    let admission = Arc::new(tokio::sync::Mutex::new(()));
    if mode.starts_with("approval-") {
        use crate::permissions::*;
        std::fs::write(workspace.join("sentinel"), "before").unwrap();
        let p = normalize_requested(
            serde_json::from_value(
                json!({"preset":"workspace","rules":[{"action":"write","effect":"ask"}]}),
            )
            .unwrap(),
            PathContext {
                workspace: workspace.clone(),
                home: root.clone(),
            },
        )
        .unwrap();
        let (sender, inbox) = crate::agsdl_host_steer030::channel030();
        let attempt =
            crate::agsdl_host_flow030::FlowWorkAttempt030::registry_fixture030("native-command");
        let tasks = crate::tasks::StreamTasks::default();
        let parent = format!(
            "flow030:{}:{}",
            attempt.identity().system_start_id,
            attempt.start_effect_id()
        );
        approval_owner = Some((tasks.clone(), parent));
        let consumed = mode
            .starts_with("approval-rpc-")
            .then(|| Arc::new(tokio::sync::Notify::new()));
        if let Some(consumed) = &consumed {
            let sender = sender.clone();
            let attempt = attempt.clone();
            let file = workspace.join("sentinel.started");
            let consumed = consumed.clone();
            rpc_steer = Some(tokio::spawn(async move {
                while !file.exists() {
                    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                }
                let effect = crate::persistence::flow030::FlowEffect030 {
                    id: "steer-test".into(),
                    identity: attempt.identity().clone(),
                    revision: "2".into(),
                    kind: FlowEffectKind030::Steer {
                        work: crate::persistence::flow030::WorkRef030 {
                            activation_id: attempt.work().activation_id.clone(),
                            start_effect_id: attempt.start_effect_id().into(),
                            agent_instance_id: attempt.work().agent_instance_id.clone(),
                        },
                        delivery_activation_id: "nudge".into(),
                        message_json: r#"{"prompt":"Update the changelog"}"#.into(),
                        occurrence: None,
                        sender: None,
                    },
                };
                let receipt = sender.deliver(&effect, &attempt).await.unwrap();
                assert!(
                    receipt.consumed(),
                    "a sent steer must keep its consumption receipt"
                );
                consumed.notify_one();
            }));
        }
        approval_context = Some(SteerContext030 {
            retry: Default::default(),
            operator: None,
            inbox,
            tasks,
            attempt,
            document: json!({}),
            approvals: Some(Arc::new(TestCommandApprovals {
                accept: matches!(mode, "approval-yes" | "approval-steer")
                    || mode.starts_with("approval-rpc-")
                    || mode.starts_with("approval-auth"),
                stop: mode == "approval-stop",
                file: workspace.join("sentinel"),
                calls: approval_calls.clone(),
                admission: admission.clone(),
                steer: (mode == "approval-steer").then_some(sender),
                consumed,
                wait_auth: mode
                    .starts_with("approval-auth")
                    .then(|| root.join("ordinary.json.attested")),
            })),
            policy: EffectivePolicy::new(p.clone(), p.clone(), p),
            root: workspace.to_str().unwrap().into(),
            auto_plan: false,
            sources: None,
            skills: Vec::new(),
        });
    }
    let owned_attempt = approval_context.as_ref().map(|c| c.attempt.clone());
    let run_workspace = workspace.clone();
    let session = async move {
        let result = executor
            .session(
                &mut client,
                &profile,
                run_workspace.to_str().unwrap(),
                read_only,
                "fixture",
                &frozen,
                &("run".into(), "instance".into()),
                "instructions",
                "mission",
                &BTreeMap::from([("note".into(), "data".into())]),
                &sink,
                &CancellationToken::new(),
                &mut None,
                &mut None,
                &mut PendingSteer030::default(),
                approval_context.as_mut(),
            )
            .await;
        drop(client);
        let _ = child.kill().await;
        result
    };
    let result = if let Some((tasks, parent)) = &approval_owner {
        let (done, received) = tokio::sync::oneshot::channel();
        tasks
            .start_agent030(
                parent.clone(),
                owned_attempt.as_ref().unwrap(),
                async move {
                    let _ = done.send(session.await);
                },
            )
            .unwrap();
        received.await.unwrap()
    } else {
        session.await
    };
    if let Some(delivery) = rpc_steer {
        delivery.await.unwrap();
    }
    if let Some((tasks, parent)) = approval_owner {
        tasks.cancel_owned(&parent).await.unwrap();
    }
    assert!(
        admission.try_lock().is_ok(),
        "approval admission is still held"
    );
    let mut events = seen.lock().unwrap().clone();
    if mode.starts_with("approval-") {
        events.push(json!({"nativeAnswers":*approval_calls.lock().unwrap(),"file":std::fs::read_to_string(workspace.join("sentinel")).unwrap()}));
    }
    (result, events)
}

struct TestCommandApprovals {
    accept: bool,
    stop: bool,
    file: std::path::PathBuf,
    calls: Arc<StdMutex<Vec<bool>>>,
    admission: Arc<tokio::sync::Mutex<()>>,
    steer: Option<crate::agsdl_host_steer030::SteerSender030>,
    consumed: Option<Arc<tokio::sync::Notify>>,
    wait_auth: Option<std::path::PathBuf>,
}
impl CommandApprovals030 for TestCommandApprovals {
    fn answer<'a>(
        &'a self,
        attempt: &'a crate::agsdl_host_flow030::FlowWorkAttempt030,
        _: Value,
        _: &'a CancellationToken,
        respond: crate::agsdl_host_action_approval030::Respond030<'a>,
    ) -> BoxFuture<'a, HostResult<()>> {
        Box::pin(async move {
            if let Some(path) = &self.wait_auth {
                std::fs::write(path.with_extension("waiting"), b"").unwrap();
                tokio::time::timeout(std::time::Duration::from_secs(5), async {
                    while !path.exists() {
                        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                    }
                })
                .await
                .unwrap();
            }
            if let Some(sender) = &self.steer {
                use crate::persistence::flow030::{FlowEffect030, FlowEffectKind030, WorkRef030};
                let gate = Arc::new(tokio::sync::Mutex::new(()));
                let held = gate.clone().lock_owned().await;
                let attempt = attempt.clone();
                let sender = sender.clone();
                let effect = FlowEffect030 {
                    id: "pending-steer".into(),
                    identity: attempt.identity().clone(),
                    revision: "2".into(),
                    kind: FlowEffectKind030::Steer {
                        work: WorkRef030 {
                            activation_id: attempt.work().activation_id.clone(),
                            start_effect_id: attempt.start_effect_id().into(),
                            agent_instance_id: attempt.work().agent_instance_id.clone(),
                        },
                        delivery_activation_id: "nudge".into(),
                        message_json: "{}".into(),
                        occurrence: None,
                        sender: None,
                    },
                };
                let delivery = tokio::spawn(async move {
                    let receipt = sender.deliver(&effect, &attempt).await.unwrap();
                    assert!(!receipt.consumed());
                    drop(held);
                });
                let _gate = gate.lock().await;
                delivery.await.unwrap();
            }
            // Model the admission gate held until the sent steer is consumed.
            if let Some(consumed) = &self.consumed {
                consumed.notified().await;
            }
            assert_eq!(std::fs::read_to_string(&self.file).unwrap(), "before");
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            assert_eq!(std::fs::read_to_string(&self.file).unwrap(), "before");
            if self.stop {
                return Err(failure(
                    "STOP_PENDING",
                    "approval",
                    "Stopped before native response",
                ));
            }
            let _admission = self.admission.lock().await;
            self.calls.lock().unwrap().push(self.accept);
            respond(self.accept).await
        })
    }
}

#[cfg(unix)]
#[tokio::test]
async fn external_auth_refresh_during_human_wait_preserves_the_real_approval() {
    for mode in [
        "approval-auth",
        "approval-auth-slow",
        "approval-auth-foreign",
        "approval-auth-profile",
    ] {
        let (result, events) = fake_session(mode, true).await;
        if matches!(mode, "approval-auth" | "approval-auth-slow") {
            result.unwrap();
            assert_eq!(events.last().unwrap()["file"], "after");
            assert_eq!(events.last().unwrap()["nativeAnswers"], json!([true]));
        } else {
            assert_eq!(
                result.unwrap_err().code,
                if mode == "approval-auth-foreign" {
                    "CODEX_AUTH_ACCOUNT_CHANGED"
                } else {
                    "CODEX_PROFILE_UNQUALIFIED"
                }
            );
            assert_eq!(events.last().unwrap()["file"], "before");
            assert_eq!(events.last().unwrap()["nativeAnswers"], json!([]));
        }
        let public = serde_json::to_string(&events).unwrap();
        assert!(!public.contains("accessToken") && !public.contains("SYNTHETIC_REFRESH"));
    }
}
#[cfg(unix)]
#[tokio::test]
async fn stalled_external_auth_refresh_does_not_hold_approval_admission() {
    let (result, events) = tokio::time::timeout(
        std::time::Duration::from_secs(14),
        fake_session("approval-auth-stalled", true),
    )
    .await
    .expect("stalled refresh must release approval admission within the reply budget");
    assert_eq!(result.unwrap_err().code, "CODEX_AUTH_TIMEOUT");
    assert_eq!(events.last().unwrap()["file"], "before");
    assert_eq!(events.last().unwrap()["nativeAnswers"], json!([true]));
}

#[tokio::test]
async fn native_command_callback_waits_for_the_person_and_never_approves_an_unknown_scope() {
    for mode in [
        "approval-yes",
        "approval-no",
        "approval-missing",
        "approval-stop",
        "approval-steer",
    ] {
        let (result, events) =
            tokio::time::timeout(std::time::Duration::from_secs(10), fake_session(mode, true))
                .await
                .expect("native approval and queued steer deadlocked");
        if mode == "approval-stop" {
            assert_eq!(result.unwrap_err().code, "STOP_PENDING");
        } else {
            result.unwrap();
        }
        let summary = events.last().unwrap();
        assert_eq!(
            summary["file"],
            if matches!(mode, "approval-yes" | "approval-steer") {
                "after"
            } else {
                "before"
            }
        );
        assert_eq!(
            summary["nativeAnswers"],
            match mode {
                "approval-yes" | "approval-steer" => json!([true]),
                "approval-no" => json!([false]),
                _ => json!([]),
            }
        );
    }
}

#[tokio::test]
async fn native_approval_during_steer_rpc_preserves_the_human_answer_and_consumption() {
    for mode in [
        "approval-rpc-before-response",
        "approval-rpc-after-response",
    ] {
        let (result, events) =
            tokio::time::timeout(std::time::Duration::from_secs(10), fake_session(mode, true))
                .await
                .expect("approval and steer consumption deadlocked");
        result.unwrap();
        assert_eq!(events.last().unwrap()["nativeAnswers"], json!([true]));
        assert_eq!(events.last().unwrap()["file"], "after");
        assert_eq!(events.iter().filter(|e| e["kind"] == "submit").count(), 1);
    }
}

#[tokio::test]
async fn fake_app_server_success_correction_and_read_only() {
    for (mode, read_only, submissions) in [
        ("ok", true, 1),
        ("correct", false, 2),
        ("exhausted", false, 1),
        ("invalid_envelope", false, 2),
        ("internal_contract", false, 2),
    ] {
        let (result, events) = fake_session(mode, read_only).await;
        result.unwrap();
        assert_eq!(
            events
                .iter()
                .filter(|event| event["kind"] == "submit")
                .count(),
            submissions
        );
        assert_eq!(
            events
                .iter()
                .filter(|event| event["kind"] == "visibleText")
                .count(),
            if mode == "invalid_envelope" {
                1
            } else {
                submissions
            }
        );
        let receipt = controller_receipt(
            test_contract(json!(["approve"]), if mode == "exhausted" { 0 } else { 2 }),
            events,
        )
        .await;
        let receipt: Value = argentic_core::durable_json::value(&receipt.receipt_json).unwrap();
        if mode == "exhausted" {
            assert_eq!(receipt["decision"]["kind"], "stopping");
            assert_eq!(receipt["decision"]["code"], "OUTPUT_INVALID");
        } else {
            assert_eq!(receipt["decision"]["kind"], "accepted");
            assert_eq!(receipt["decision"]["output"]["choice"], "approve");
        }
    }
}
#[tokio::test]
async fn diagnostic_native_failure_keeps_only_a_correlated_fixed_category() {
    for (mode, expected) in [
        ("diagnostic-sandbox", "CODEX_TURN_SANDBOX_ERROR"),
        ("diagnostic-unknown", "CODEX_TURN_FAILED"),
        ("diagnostic-foreign", "CORRELATION"),
    ] {
        let (result, events) = fake_session(mode, true).await;
        let error = result.unwrap_err();
        assert_eq!(error.code, expected, "{mode}");
        assert!(!serde_json::to_string(&error)
            .unwrap()
            .contains("SYNTHETIC_NATIVE_SECRET"));
        assert!(events.is_empty());
    }
    let (result, _) = fake_session("diagnostic-retry", true).await;
    result.unwrap();
}
#[tokio::test]
async fn fresh_install_ceiling_reaches_the_app_server_policy() {
    use crate::permissions::{
        normalize_requested, EffectivePolicy, PathContext, Preset, RequestedPermissions,
    };
    let temp = tempfile::tempdir().unwrap();
    let config = std::future::ready(Ok::<_, std::io::Error>(crate::test_context::context(
        temp.path().join("config"),
    )))
    .await
    .unwrap();
    let lease = config.lock_execution_tools("fresh-project").await.unwrap();
    let root = temp.path().canonicalize().unwrap();
    let context = PathContext {
        workspace: root.clone(),
        home: root,
    };
    let requested = normalize_requested(
        RequestedPermissions::Preset(Preset::Workspace),
        context.clone(),
    )
    .unwrap();
    let host = normalize_requested(lease.agsdl_host_permissions.clone(), context).unwrap();
    let policy = EffectivePolicy::new(requested, host.clone(), host);
    let read_only = codex_read_only030(&policy).unwrap();
    assert!(
        read_only,
        "a fresh install must preserve its approved read-only ceiling"
    );
    let (result, events) = fake_session("ok", read_only).await;
    result.unwrap();
    assert_eq!(
        events
            .iter()
            .filter(|event| event["kind"] == "submit")
            .count(),
        1
    );
}
#[tokio::test]
async fn fake_app_server_protocol_error_fails() {
    let (result, _) = fake_session("error", false).await;
    assert_eq!(result.unwrap_err().code, "CODEX_REQUEST_FAILED");
}
#[tokio::test]
async fn unclassified_codex_answers_cannot_be_accepted_as_silence() {
    for mode in ["missing-phase", "partial-answer"] {
        let (result, events) = fake_session(mode, true).await;
        assert_eq!(result.unwrap_err().pointer, "finalMessagePhase");
        assert!(!events
            .iter()
            .any(|e| e["kind"] == "turnEnded" || e["kind"] == "submit"));
    }
}
#[tokio::test]
async fn resumed_work_requires_delivery_of_current_developer_instructions() {
    let (result, events) = fake_session("inject_error", true).await;
    assert_eq!(result.unwrap_err().code, "CODEX_REQUEST_FAILED");
    assert!(
        events.is_empty(),
        "a work must not start with stale requirements"
    );
}
