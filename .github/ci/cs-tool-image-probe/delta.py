"""Transfer a tested image to isolated rehearsal sites without re-uploading public base layers."""
import hashlib
import io
import json
from pathlib import Path
import sys
import tarfile

def member(t, name):
    return t.extractfile(name).read()

def add(t, name, data):
    h=tarfile.TarInfo(name)
    h.size=len(data)
    t.addfile(h, io.BytesIO(data))

def copy(src, dest, old_name, new_name):
    h=tarfile.TarInfo(new_name)
    h.size=src.getmember(old_name).size
    dest.addfile(h, src.extractfile(old_name))

def metadata(t):
    one,=json.loads(member(t,'manifest.json'))
    config=member(t,one['Config'])
    return config,one['Layers']

def pack():
    with tarfile.open(sys.argv[2]) as all_layers, tarfile.open(sys.argv[3], 'w:gz', compresslevel=4) as delta:
        config,layers=metadata(all_layers)
        add(delta, 'config.json', config)
        copy(all_layers,delta,layers[-1],'layer')

def load():
    with tarfile.open(sys.argv[2]) as base, tarfile.open(sys.argv[3], 'r:gz') as delta:
        base_config,base_layers=metadata(base)
        config=member(delta,'config.json')
        expected=json.loads(config)['rootfs']['diff_ids']
        assert expected[:-1]==json.loads(base_config)['rootfs']['diff_ids']
        assert len(base_layers)+1==len(expected)
        config_name=hashlib.sha256(config).hexdigest()+'.json'
        names=['layer-'+str(i)+'.tar' for i in range(len(expected))]
        manifest=[{'Config':config_name,'RepoTags':['cs-coverage-tools:probe'],'Layers':names}]
        with tarfile.open(fileobj=sys.stdout.buffer,mode='w|') as target:
            add(target, config_name, config)
            add(target, 'manifest.json', json.dumps(manifest).encode())
            for old,new in zip(base_layers,names):
                copy(base,target,old,new)
            copy(delta,target,'layer',names[-1])

def verify():
    with tarfile.open(sys.argv[2]) as archive:
        config,layers=metadata(archive)
        digest='sha256:'+hashlib.sha256(config).hexdigest()
        print('Re-exported linux/amd64 configuration',digest,'with',len(layers),'layers')
        if digest!=sys.argv[3]:
            raise ValueError('imported configuration differs from the tested producer image')

if __name__=='__main__':
    {'pack':pack,'load':load,'verify':verify}[sys.argv[1]]()
