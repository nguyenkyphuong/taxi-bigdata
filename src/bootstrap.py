"""Taxi distributed bootstrap candidate. Explicit phases; single owner/kernel.
The private phase files are adapted from the accepted implementation bundle.
Do not import or execute those files independently.
"""
import os, sys, re, csv, json, time, hashlib, shutil, signal, platform, subprocess, urllib.error, uuid
from pathlib import Path
import psutil
import config_loader as cl
import artifact_manager as am
from hdfs_artifact_adapter import HDFSArtifactAdapter
from resource_monitor import ResourceMonitor

GIB = 1024**3
RAW_BYTES = 13_546_657_761
BASE = Path(__file__).resolve().parent.parent

class Bootstrap:
    def __init__(self, root):
        if not __debug__:
            raise RuntimeError('Assertions must be enabled')
        self.root = Path(root).resolve()
        self.runtime = Path('/content/taxi_distributed_runtime')
        self.policy = cl.load_project_config(BASE)
        self.templates = cl.read_json(BASE/'configs/bootstrap_templates.json')
        self.ns = {'__name__':'taxi_bootstrap_runtime', 'ROOT':self.root,
                   'file_sha256':cl.sha256_file, 'sha256_file':cl.sha256_file,
                   'protected_file_sha256':cl.protected_file_sha256,
                   'MANIFEST_PATH':self.root/'data_manifest.csv', 'GiB':GIB,
                   'signal':signal, 'urllib':__import__('urllib'), 're':re,
                   'os':os, 'sys':sys, 'time':time, 'subprocess':subprocess}
        self.done = set()
        self.evidence = {}

    def _phase(self, name):
        path = BASE/'src'/f'_bootstrap_{name}.py'
        exec(compile(path.read_text(), str(path), 'exec'), self.ns)

    def _require(self, n):
        if n not in self.done:
            raise RuntimeError(f'Complete B{n} first')

    def _protect(self):
        for name, digest in self.ns['PROTECTED_HASHES'].items():
            if cl.protected_file_sha256(name) != digest:
                raise RuntimeError(f'Protected file changed: {name}')

    def _services(self):
        names = {'NameNode','DataNode','SecondaryNameNode','ResourceManager','NodeManager','JobHistoryServer','ApplicationMaster','CoarseGrainedExecutorBackend'}
        found = []
        for p in psutil.process_iter(['pid','cmdline']):
            try:
                for arg in p.info['cmdline'] or []:
                    if arg.startswith(('org.apache.hadoop.','org.apache.spark.')) and arg.rsplit('.',1)[-1] in names:
                        found.append(p.pid); break
            except (psutil.NoSuchProcess,psutil.AccessDenied,psutil.ZombieProcess):
                continue
        return set(found)

    def b1(self):
        manifest = self.ns['MANIFEST_PATH']
        assert self.root.is_dir() and (self.root/'data/raw').is_dir()
        assert cl.sha256_file(manifest) == self.templates['manifest_sha256'], 'Manifest changed'
        with manifest.open(newline='',encoding='utf-8-sig') as f:
            rows=list(csv.DictReader(f))
        assert len(rows)==129 and sum(int(x['size_bytes']) for x in rows)==RAW_BYTES
        assert len({x['relative_path'] for x in rows})==129
        assert all(re.fullmatch(r'[a-fA-F0-9]{64}',x['sha256']) for x in rows)
        assert platform.system()=='Linux' and platform.machine()=='x86_64'
        assert os.geteuid()==0
        assert all(shutil.which(x) for x in ('ip','ss','bash','tar'))
        resources=cl.detect_resources('/content')
        req=self.policy['runtime_requirements']
        assert resources['cpu_cores']>=req['minimum_cpu_cores']
        assert resources['ram_total_bytes']>=req['minimum_total_ram_gib']*GIB
        if 3 in self.done:
            self.health()
            mode='OWNED_RUNTIME_REUSE'
        else:
            if self._services():
                raise RuntimeError('Existing unowned Hadoop/Spark services; stop for inspection. No changes made.')
            # Refuse partial or previously initialized cluster; never auto-format it.
            for p in [self.runtime/'master/namenode',self.runtime/'namenode',*self.runtime.glob('workers/*/datanode')]:
                if p.exists() and any(p.iterdir()):
                    raise RuntimeError(f'Existing HDFS metadata: {p}. Manual inspection required.')
            assert resources['ram_available_bytes']>=req['minimum_available_ram_gib_before_bootstrap']*GIB
            budget=cl.estimate_storage_requirement(self.policy, RAW_BYTES,cache_allowance_bytes=RAW_BYTES)
            assert resources['physical_disk_free_bytes']>=budget['required_free_bytes'], 'Insufficient physical disk'
            mode='FRESH_RUNTIME'
        if 1 not in self.done:
            protected=[manifest, self.root/'docs/paper_review.md',self.root/'docs/environment_setup.md',self.root/'notebooks/00_bootstrap_environment.ipynb']
            assert all(p.is_file() for p in protected), "Protected project file missing"
            hashes={str(p):cl.protected_file_sha256(p) for p in protected}
            self.ns['PROTECTED_HASHES']=hashes
            self.ns['DISTRIBUTED_PREFLIGHT_RESULT']={'status':'PASS','protected_hashes':{str(Path(p).relative_to(self.root)):v for p,v in hashes.items()}}
        self._protect()
        self.evidence['B1']={'status':'PASS','mode':mode,'resources':resources}
        self.done.add(1)
        print(json.dumps(self.evidence['B1'],indent=2)); print('===== B1 PREFLIGHT: PASS =====')
        return self.evidence['B1']

    def b2(self):
        self._require(1); self._protect()
        if 2 not in self.done:
            assert not self._services(), 'Unowned services detected'
            self._phase('installer')
            import importlib
            importlib.invalidate_caches()
            importlib.import_module('hive_artifact_adapter')
            n=self.ns
            n['DISTRIBUTED_RUNTIME_ROOT']=self.runtime
            n['DISTRIBUTED_SOFTWARE_RESULT']={'status':'PASS','hadoop_home':str(n['HADOOP_HOME']),'java11_home':str(n['HADOOP_JAVA_HOME']),'java17_home':str(n['SPARK_JAVA_HOME']),'spark_home':str(n['SPARK_HOME']),'runtime_root':str(self.runtime)}
            self.evidence['B2']=n['SOFTWARE_INSTALLATION_RESULT']
            self.done.add(2)
        else:
            print('Verified installation in this bootstrap instance: REUSED')
        self._protect(); print('===== B2 SOFTWARE: PASS =====')
        return self.evidence['B2']

    def b3(self):
        self._require(2); self._protect()
        if 3 in self.done:
            self.health(); print('===== B3 OWNED CLUSTER REUSE: PASS ====='); return self.evidence['B3']
        # Recheck immediately before cluster creation.
        self.b1()
        self._phase('network')
        self._phase('hadoop')
        n=self.ns
        def active_yarn_apps():
            data=n['get_local_json'](n['RM_HTTP']+'/ws/v1/cluster/apps?states=NEW,NEW_SAVING,SUBMITTED,ACCEPTED,RUNNING')
            return (data.get('apps') or {}).get('app') or []
        n['active_yarn_apps']=active_yarn_apps
        self._phase('supervisor')
        self.xml_hashes={str(p.relative_to(self.runtime)):cl.sha256_file(p) for d in [self.runtime/'master/conf',*self.runtime.glob('workers/*/conf')] for p in d.glob('*.xml') if p.name in {'core-site.xml','hdfs-site.xml','yarn-site.xml','mapred-site.xml','capacity-scheduler.xml'}}
        assert len(self.xml_hashes)==20
        self.health(); self._protect()
        self.evidence['B3']=n['DISTRIBUTED_HADOOP_RESULT']
        self.done.add(3); print('===== B3 CLUSTER: PASS ====='); return self.evidence['B3']

    def health(self):
        n=self.ns
        assert len(n['DISTRIBUTED_PROCESSES'])==10
        n['verify_processes_alive']()
        assert self._services()=={p.pid for p in n['DISTRIBUTED_PROCESSES'].values()}, 'Unexpected daemon ownership or active Spark containers'
        dn=n['get_live_datanodes'](); nm=n['get_running_nodemanagers']()
        assert len(dn)==3 and len(nm)==3
        assert {int(v.get('xferaddr',k).rsplit(':',1)[-1]) for k,v in dn.items()}=={w['ports']['datanode_transfer'] for w in n['WORKERS']}
        assert {x['id'] for x in nm}=={f"{w['ip']}:{w['ports']['nodemanager_rpc']}" for w in n['WORKERS']}
        metrics=n['get_local_json'](n['RM_HTTP']+'/ws/v1/cluster/metrics')['clusterMetrics']
        assert int(metrics['totalMB'])==24576 and int(metrics['totalVirtualCores'])==6
        assert not n['active_yarn_apps']()
        assert 'OFF' in n['run_cluster_command']('hdfs','dfsadmin','-safemode','get')
        for p,h in getattr(self,'xml_hashes',{}).items(): assert cl.sha256_file(self.runtime/p)==h
        return {'daemons':10,'datanodes':3,'nodemanagers':3,'yarn_memory_mb':24576,'yarn_vcores':6}

    def _resolve(self, spark=None,hive=None):
        n=self.ns
        s=dict(spark or self.templates['spark_settings'])
        h=dict(hive or self.templates['hive_settings'])
        java=n['DISTRIBUTED_SOFTWARE_RESULT']['java17_home']
        s.update({'spark.yarn.appMasterEnv.JAVA_HOME':java,'spark.executorEnv.JAVA_HOME':java,'spark.executorEnv.PYSPARK_PYTHON':sys.executable,'spark.pyspark.python':sys.executable})
        resolved=cl.resolve_runtime_config(self.policy,cl.detect_resources('/content'),RAW_BYTES,topology=n['TOPOLOGY'],runtime_root=self.runtime,spark_settings=s,hive_settings=h,phase='active')
        self.resolved=resolved
        self.adapter=HDFSArtifactAdapter(resolved,self.policy,n['DH_HOME'],n['MASTER_ENV'],self.runtime)
        n['checksum_adapter']=self.adapter
        return resolved

    def b4(self):
        self._require(3); self.health(); self._protect(); self._resolve()
        self._phase('raw')
        result=self.ns['DISTRIBUTED_RAW_RECOVERY_RESULT']
        assert result['verified_files']==129 and result['logical_blocks']==163 and result['block_replicas']==326
        self.evidence['B4']=result; self.done.add(4)
        self.health(); self._protect(); print('===== B4 RAW RECOVERY: PASS ====='); return result

    def submit(self, script, args=(), *, hive=True, name=None, settings=None, timeout=600):
        self._require(3); self.health()
        n=self.ns
        config=dict(self.resolved['hive_settings' if hive else 'spark_settings'])
        overrides=dict(settings or {})
        allowed={'spark.eventLog.compress','spark.eventLog.rolling.enabled','spark.sql.shuffle.partitions'}
        if set(overrides)-allowed: raise ValueError('Unapproved runtime override')
        config.update(overrides)
        if config['spark.master']!='yarn' or config['spark.submit.deployMode']!='client': raise ValueError('YARN client mode required')
        name=name or 'taxi_'+uuid.uuid4().hex
        config['spark.app.name']=name
        cmd=[str(n['DSPARK_HOME']/'bin/spark-submit')]
        for k,v in config.items(): cmd.extend(['--conf',f'{k}={v}'])
        cmd.extend([str(Path(script).resolve()),*map(str,args)])
        log=n['SPARK_LOGS_V2']/(uuid.uuid4().hex+'.log')
        monitor=ResourceMonitor(interval_seconds=1.0,disk_path=self.runtime,resource_manager_url=n['RM_HTTP'],daemon_pids={k:p.pid for k,p in n['DISTRIBUTED_PROCESSES'].items()})
        with monitor:
            result=n['run_benchmark_command'](cmd,n['SPARK_ENV_V2'],log,monitor,name,timeout=timeout)
        return result,monitor.summary()

    def b5(self):
        self._require(4); self.health(); self._protect()
        if 5 in self.done:
            self._resolve(self.ns['SPARK_SETTINGS_V2'],self.ns['HIVE_SETTINGS_V2']); print('===== B5 PREPARED SESSION REUSED ====='); return self.evidence['B5']
        self._phase('spark'); self._phase('hive')
        n=self.ns; self._resolve(n['SPARK_SETTINGS_V2'],n['HIVE_SETTINGS_V2'])
        script=self.runtime/'spark'/('bootstrap_hive_'+uuid.uuid4().hex+'.py')
        script.write_text('''from pyspark.sql import SparkSession\nspark=SparkSession.builder.enableHiveSupport().getOrCreate()\ntry:\n    assert spark.sparkContext.master=="yarn"\n    assert spark.conf.get("spark.sql.catalogImplementation")=="hive"\n    for db in ("taxi_bigdata","taxi_smoke_test"):\n        spark.sql("CREATE DATABASE IF NOT EXISTS "+db)\n    assert spark.range(1000).count()==1000\n    print("BOOTSTRAP_HIVE_CHECK=PASS",flush=True)\nfinally:\n    spark.stop()\n''')
        result,monitor=self.submit(script,settings={'spark.eventLog.compress':'false','spark.eventLog.rolling.enabled':'false'})
        assert 'BOOTSTRAP_HIVE_CHECK=PASS' in Path(result['log_path']).read_text()
        assert not monitor['sampling_errors']
        self.evidence['B5']={'status':'PASS','application':result,'monitor':monitor,'configuration':self.resolved,'hive_catalog':'hive'}
        self.done.add(5); self.health(); self._protect(); print('===== B5 SPARK/HIVE: PASS ====='); return self.evidence['B5']

    def b6(self, requests=()):
        self._require(5); self.health(); self._protect()
        results=[]
        for request in requests:
            category=request['category']; artifact_id=request['artifact_id']; dest=request['hdfs_destination']
            if category not in {'processed','snapshot','features','model'}: raise ValueError('Only explicit research payload recovery supported here')
            directory=am.artifact_path(self.root,category,artifact_id)
            manifest=am.load_artifact_manifest(directory); am.verify_artifact(directory)
            assert manifest['category']==category
            expected={x['relative_path']:{'size_bytes':x['size_bytes'],'sha256':x['sha256']} for x in manifest['files']}
            if self.adapter.exists(dest,category):
                self.adapter.verify_content(dest,category,expected); self.adapter.verify_replication(dest,category); action='REUSED'
            else:
                self.adapter.restore(directory,dest,category); action='RESTORED'
            results.append({'artifact_id':artifact_id,'destination':dest,'action':action})
        self.evidence['B6']={'status':'PASS','payloads':results,'metadata_auto_restore':False}
        self.done.add(6); print('===== B6 EXPLICIT PAYLOAD RECOVERY: PASS ====='); return self.evidence['B6']

    def b7(self):
        self._require(6); info=self.health(); self._protect(); n=self.ns
        blocks=n['parse_raw_fsck'](n['run_cluster_command']('hdfs','fsck','/taxi-bigdata/raw','-files','-blocks','-locations'))
        assert len(blocks)==163 and sum(x['replica_count'] for x in blocks)==326
        self.evidence['B7']={'status':'PASS','health':info,'raw_blocks':163,'raw_replicas':326,'raw_sha256':self.evidence['B4']['sha256_verification'],'physical_hosts':1,'official_migration_committed':False,'research_started':False}
        directory=self.root/'cache/bootstrap_v2_acceptance'; directory.mkdir(parents=True,exist_ok=True)
        path=directory/('bootstrap_'+uuid.uuid4().hex+'.json')
        with path.open('x') as f: json.dump(self.evidence,f,indent=2,default=str)
        assert json.loads(path.read_text())['B7']['status']=='PASS'
        self.done.add(7)
        print('Evidence:',path); print('===== BOOTSTRAP V2 CANDIDATE: PASS ====='); return self.evidence['B7']
