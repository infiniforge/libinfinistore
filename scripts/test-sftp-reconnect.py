#!/usr/bin/env python3
"""Generated loopback OpenSSH/connection-drop fixture for the real Store JSch APIs."""
from pathlib import Path
import argparse, getpass, os, select, socket, subprocess, tempfile, threading, time
ROOT=Path(__file__).resolve().parents[1]
p=argparse.ArgumentParser(description=__doc__)
p.add_argument('--gradle-root',type=Path,default=ROOT)
p.add_argument('--task',default=':store-android:testDebugUnitTest')
p.add_argument('gradle_args',nargs=argparse.REMAINDER)
a=p.parse_args()

def port():
 with socket.socket() as sock:
  sock.bind(('127.0.0.1',0));return sock.getsockname()[1]

with tempfile.TemporaryDirectory(prefix='sftp-reconnect-',dir=ROOT/'build') as directory:
 work=Path(directory);server_port=port()
 for name in ['host-key','client-key']:
  subprocess.run(['ssh-keygen','-q','-t','rsa','-b','2048','-m','PEM','-N','','-f',str(work/name)],check=True)
 config=work/'sshd.conf'
 config.write_text(f'''Port {server_port}
ListenAddress 127.0.0.1
HostKey {work/'host-key'}
PidFile {work/'sshd.pid'}
AuthorizedKeysFile {work/'client-key.pub'}
StrictModes no
PasswordAuthentication no
KbdInteractiveAuthentication no
Subsystem sftp internal-sftp
LogLevel ERROR
''')
 server_log=(work/'sshd.log').open('w')
 server=subprocess.Popen(['sshd','-D','-e','-f',str(config)],stdout=server_log,stderr=subprocess.STDOUT)
 listener=socket.socket();listener.bind(('127.0.0.1',0));listener.listen();listener.settimeout(.2)
 (work/'port').write_text(str(listener.getsockname()[1]));(work/'user').write_text(getpass.getuser());(work/'connections').write_text('');(work/'traffic').write_text('')
 data=bytes((i*31)%256 for i in range(65536));(work/'source.bin').write_bytes(data*128)
 stop=threading.Event();threads=[];sockets=[];mutex=threading.Lock();latest=[None]
 def relay(client):
  upstream=None;mode='flow'
  try:
   upstream=socket.create_connection(('127.0.0.1',server_port),timeout=3)
   with mutex:
    with (work/'connections').open('a') as out:out.write('connected\n')
    sockets.extend([client,upstream]);latest[0]=client
   while not stop.is_set():
    ready,_,_=select.select([client,upstream],[],[],.1)
    if (work/'drop').exists() and latest[0] is client:
     with mutex:
      if (work/'drop').exists() and latest[0] is client:
       (work/'drop').unlink();return
    if (work/'stall').exists() and latest[0] is client:
     with mutex:
      if (work/'stall').exists() and latest[0] is client:
       (work/'stall').unlink();mode='stall'
    for source in ready:
     chunk=source.recv(65536)
     if not chunk:return
     if mode=='flow':
      if source is client:
       with (work/'traffic').open('a') as out:out.write(str(len(chunk))+'\n')
      (upstream if source is client else client).sendall(chunk)
  except (OSError,ValueError):pass
  finally:
   for sock in [client,upstream]:
    if sock:
     try:sock.shutdown(socket.SHUT_RDWR)
     except OSError:pass
     sock.close()
 def accept():
  while not stop.is_set():
   try:client,_=listener.accept()
   except socket.timeout:continue
   except OSError:return
   thread=threading.Thread(target=relay,args=(client,),daemon=True);threads.append(thread);thread.start()
 try:
  for _ in range(50):
   if server.poll() is not None:raise RuntimeError((work/'sshd.log').read_text())
   try:
    with socket.create_connection(('127.0.0.1',server_port),timeout=.2):pass
    break
   except OSError:time.sleep(.1)
  else:raise RuntimeError('Local fixture SSH server did not start')
  threading.Thread(target=accept,daemon=True).start()
  env={k:v for k,v in os.environ.items() if not k.startswith('INFINIFOLDER_SFTP_')};env['INFINISTORE_RECONNECT_FIXTURE']=str(work)
  extra=a.gradle_args[1:] if a.gradle_args[:1]==['--'] else a.gradle_args
  result=subprocess.run(['./gradlew',a.task,*extra],cwd=a.gradle_root,env=env)
  if result.returncode:print('Local SSH fixture:',(work/'sshd.log').read_text())
  raise SystemExit(result.returncode)
 finally:
  stop.set();listener.close()
  with mutex:
   for sock in sockets:
    try:sock.shutdown(socket.SHUT_RDWR)
    except OSError:pass
  for thread in threads:thread.join(timeout=2)
  server.terminate();server.wait(timeout=5);server_log.close()
