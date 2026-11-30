#!/usr/bin/env python3
"""Configure local Hive and start/check native services; no systemd required."""
import argparse
import glob
import hashlib
import os
from pathlib import Path
import secrets
import shutil
import shlex
import subprocess
import sys
import tarfile
import tempfile
from urllib.error import URLError
import urllib.request
from xml.sax.saxutils import escape

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from dotenv import load_dotenv, set_key
from nasa_etl import config
from nasa_etl.paths import DEFAULT_CONFIG, SCHEMA
import psycopg2
from psycopg2 import sql
from pymongo import MongoClient

load_dotenv(ROOT / ".env")
WORK = ROOT / "work"


def run(args, **kwargs):
    print("Running", args[0], flush=True)
    try:
        return subprocess.run([str(a) for a in args], check=True, **kwargs)
    except subprocess.CalledProcessError as exc:
        raise RuntimeError(f"{Path(args[0]).name} failed with exit code {exc.returncode}; see output above") from None


# Digests from the release's .sha512 (Hadoop) and .sha256 (Hive) sidecars.
TOOL_HASHES = {
    "hadoop-3.3.6": ("sha512", "de3eaca2e0517e4b569a88b63c89fae19cb8ac6c01ff990f1ff8f0cc0f3128c8"
                               "e8a23db01577ca562a0e0bb1b4a3889f8c74384e609cd55e537aada3dcaa9f8a"),
    "apache-hive-3.1.3-bin": ("sha256", "0c9b6a6359a7341b6029cc9347435ee7b379f93846f779d710b13f795b54bb16"),
    # Pig 0.18.0: PGP-verified against Apache's KEYS (primary key D961 BBE2 8EF3 56AF 8ABD BB89 3A88 5284 EE04 E820)
    # on 2026-11-28; Apache publishes no SHA-2 sidecar for 0.18.0, only .md5 and .asc.
    "pig-0.18.0": ("sha256", "6845adb936a3c3bcc71451765953cae4103e410ba2f6c5a47cc9becade0a434a"),
}


def verify_archive(path, folder):
    algorithm, expected = TOOL_HASHES[folder]
    with path.open("rb") as src:
        if hashlib.file_digest(src, algorithm).hexdigest() != expected:
            raise RuntimeError(f"Checksum mismatch for {path.name}. Remove or replace the damaged archive and retry.")


def tool_dir(env_key, folder, urls):
    urls = (urls,) if isinstance(urls, str) else tuple(urls)
    target = Path(os.environ.get(env_key) or ROOT / "work" / "tools" / folder).expanduser().resolve()
    if not target.is_dir():
        if os.environ.get(env_key):
            raise RuntimeError(f"{env_key} points to a missing directory: {target}")
        target.parent.mkdir(parents=True, exist_ok=True)
        archive = target.parent / f"{folder}.tar.gz"
        with tempfile.TemporaryDirectory(dir=target.parent) as tmp:
            staging = Path(tmp)
            if archive.exists():
                verify_archive(archive, folder)
            else:
                partial = staging / archive.name
                for attempt, url in enumerate(urls):
                    print(f"Downloading {url}", flush=True)
                    try:
                        with urllib.request.urlopen(url, timeout=90) as source, partial.open("wb") as dest:
                            shutil.copyfileobj(source, dest)
                        verify_archive(partial, folder)  # a mirror is safe only because of this check
                        break
                    except (OSError, URLError, RuntimeError) as exc:
                        if attempt == len(urls) - 1:
                            raise
                        print(f"  failed ({exc}); trying the next mirror", flush=True)
                partial.replace(archive)
            with tarfile.open(archive) as tar:
                tar.extractall(staging, filter="data")
            (staging / folder).rename(target)
    return target


def install_hive_jar(hive_lib, name, data):
    with tempfile.TemporaryDirectory(dir=hive_lib) as tmp:
        staged = Path(tmp) / name
        staged.write_bytes(data)
        staged.replace(hive_lib / name)


def ensure_hive_collections(hive_lib, hadoop_lib):
    # Hive 3 uses org.apache.commons.collections. Hadoop 3.4 supplies collections4.
    for lib in (hive_lib, hadoop_lib):
        if any(jar.is_file() for jar in lib.glob("commons-collections-3*.jar")):
            return

    name = "commons-collections-3.2.2.jar"
    system_jar = Path("/usr/share/java/commons-collections3.jar")
    if system_jar.is_file():
        data = system_jar.read_bytes()
    else:
        url = f"https://repo.maven.apache.org/maven2/commons-collections/commons-collections/3.2.2/{name}"
        print(f"Downloading {name} for Hive", flush=True)
        try:
            with urllib.request.urlopen(url, timeout=30) as source:
                data = source.read()
        except (URLError, TimeoutError) as exc:
            raise RuntimeError(
                f"Hive needs {name}. Could not download it: {exc}. "
                "On Ubuntu, install libcommons-collections3-java and retry."
            ) from exc
        sha256 = "eeeae917917144a68a741d4c0dff66aa5c5c5fd85593ff217bced3fc8ca783b8"
        if hashlib.sha256(data).hexdigest() != sha256:
            raise RuntimeError(f"Checksum mismatch for {name} from {url}")

    install_hive_jar(hive_lib, name, data)


def ensure_hive_jars(hive, hadoop):
    hive_lib = hive / "lib"
    hadoop_lib = hadoop / "share/hadoop/common/lib"
    ensure_hive_collections(hive_lib, hadoop_lib)
    # Beeline puts Hive's jars first. Match Hadoop's Guava and Commons Lang APIs.
    for pattern in ("guava-*.jar", "commons-lang3-*.jar"):
        shared = next(hadoop_lib.glob(pattern), None)
        if shared is None:
            continue
        if not (hive_lib / shared.name).is_file():
            install_hive_jar(hive_lib, shared.name, shared.read_bytes())
        for old in hive_lib.glob(pattern):
            if old.name != shared.name:
                old.unlink(missing_ok=True)


def configure_env():
    path = ROOT / ".env"
    if not path.exists():
        with tempfile.TemporaryDirectory(dir=ROOT) as tmp:
            staged = Path(tmp) / ".env"
            staged.write_bytes((ROOT / ".env.example").read_bytes())
            staged.chmod(0o600)
            set_key(str(staged), "PG_PASSWORD", os.environ.get("PG_PASSWORD") or secrets.token_urlsafe(32))
            try:
                os.link(staged, path)
            except FileExistsError:
                pass
    load_dotenv(path)
    if not os.environ.get("PG_PASSWORD"):
        os.environ["PG_PASSWORD"] = secrets.token_urlsafe(32)
    set_key(str(path), "PG_PASSWORD", os.environ["PG_PASSWORD"])


def write_hadoop_conf(hadoop):
    """Project-owned local-mode Hadoop conf (no hadoop-env.sh, so no stray JAVA_HOME)."""
    conf = WORK / "hadoop-conf"
    conf.mkdir(parents=True, exist_ok=True)
    (WORK / "hadoop-tmp").mkdir(exist_ok=True)
    props = {"core-site.xml": {"fs.defaultFS": "file:///", "hadoop.tmp.dir": str(WORK / "hadoop-tmp")},
             "mapred-site.xml": {"mapreduce.framework.name": "local"}}
    for name, values in props.items():
        body = "".join(f"  <property><name>{escape(k)}</name><value>{escape(v)}</value></property>\n"
                       for k, v in values.items())
        (conf / name).write_text('<?xml version="1.0"?>\n<configuration>\n' + body + "</configuration>\n")
    log4j = Path(hadoop) / "etc/hadoop/log4j.properties"
    if log4j.is_file():
        shutil.copyfile(log4j, conf / "log4j.properties")


def build_java(hadoop, pig, java, source_dir=None, jar_path=None):
    """Compile java/ into work/build/nasa-etl-hadoop.jar (Java 8 bytecode). Runs at setup,
    never inside a timed run. source_dir and jar_path let `baseline-jar` build the Phase 2 jar elsewhere."""
    sources = sorted((Path(source_dir) if source_dir else ROOT / "java").rglob("*.java"))
    jar_path = Path(jar_path) if jar_path else WORK / "build" / "nasa-etl-hadoop.jar"
    build = jar_path.parent / (jar_path.stem + "-classes")
    classes = build
    shutil.rmtree(classes, ignore_errors=True)
    classes.mkdir(parents=True)
    env = {**os.environ, "JAVA_HOME": str(java), "HADOOP_CONF_DIR": str(WORK / "hadoop-conf")}
    cp = subprocess.run([str(Path(hadoop) / "bin/hadoop"), "classpath"], capture_output=True, text=True,
                        check=True, env=env).stdout.strip()
    pig_jar = Path(pig) / "pig-0.18.0-core-h3.jar"
    run([Path(java) / "bin/javac", "-source", "8", "-target", "8", "-nowarn", "-d", classes,
         "-cp", f"{cp}:{pig_jar}", *sources])
    run([Path(java) / "bin/jar", "cf", jar_path, "-C", classes, "."])
    print(f"Built {jar_path}")


def configure():
    configure_env()
    WORK.mkdir(exist_ok=True)
    java = os.environ.get("JAVA_HOME")
    if not java:
        candidates = glob.glob("/usr/lib/jvm/java-8-openjdk-*")
        if not candidates:
            raise RuntimeError("Java 8 is required for Hive 3.1.3. Set JAVA_HOME to its installation.")
        java = candidates[0]
    version = subprocess.run([str(Path(java) / "bin/java"), "-version"], capture_output=True, text=True, check=True)
    if 'version "1.8.' not in version.stderr:
        raise RuntimeError("Hive 3.1.3 requires Java 8. Fix JAVA_HOME in .env.")
    # archive.apache.org is throttled to ~100 KB/s; the mirror serves identical bytes, and the pinned
    # digest is verified before anything is extracted, so the mirror is only a faster route.
    hadoop = tool_dir("HADOOP_HOME", "hadoop-3.3.6",
                      ("https://repo.huaweicloud.com/apache/hadoop/common/hadoop-3.3.6/hadoop-3.3.6.tar.gz",
                       "https://archive.apache.org/dist/hadoop/common/hadoop-3.3.6/hadoop-3.3.6.tar.gz"))
    hive = tool_dir("HIVE_HOME", "apache-hive-3.1.3-bin",
                    ("https://repo.huaweicloud.com/apache/hive/hive-3.1.3/apache-hive-3.1.3-bin.tar.gz",
                     "https://archive.apache.org/dist/hive/hive-3.1.3/apache-hive-3.1.3-bin.tar.gz"))
    pig = tool_dir("PIG_HOME", "pig-0.18.0",
                   ("https://dlcdn.apache.org/pig/pig-0.18.0/pig-0.18.0.tar.gz",
                    "https://archive.apache.org/dist/pig/pig-0.18.0/pig-0.18.0.tar.gz"))
    ensure_hive_jars(hive, hadoop)
    write_hadoop_conf(hadoop)
    build_java(hadoop, pig, java)
    local = WORK / "hive-local"
    for name in ("conf", "warehouse", "scratch", "scratch/local", "scratch/res"):
        (local / name).mkdir(parents=True, exist_ok=True)
    # Hive checks the shared scratch root for write+execute bits for every user.
    (local / "scratch").chmod(0o733)
    props = {
        "javax.jdo.option.ConnectionURL": f"jdbc:derby:;databaseName={local}/metastore_db;create=true",
        "javax.jdo.option.ConnectionDriverName": "org.apache.derby.jdbc.EmbeddedDriver",
        "hive.metastore.warehouse.dir": f"file://{local}/warehouse",
        "hive.exec.scratchdir": str(local / "scratch"),
        "hive.exec.local.scratchdir": str(local / "scratch/local"),
        "hive.downloaded.resources.dir": str(local / "scratch/res"),
        "fs.defaultFS": "file:///", "mapreduce.framework.name": "local",
        "hive.execution.engine": "mr", "hive.exec.mode.local.auto": "true",
        "hive.exec.submit.local.task.via.child": "false",
        "hive.metastore.schema.verification": "true", "hive.support.concurrency": "false",
        "hive.server2.enable.doAs": "false",
        "hive.txn.manager": "org.apache.hadoop.hive.ql.lockmgr.DummyTxnManager",
    }
    xml = '<?xml version="1.0"?>\n<configuration>\n' + "".join(
        f"  <property><name>{escape(k)}</name><value>{escape(v)}</value></property>\n"
        for k, v in props.items()) + "</configuration>\n"
    (local / "conf/hive-site.xml").write_text(xml)
    values = {"MONGO_URI": os.environ.get("MONGO_URI", "mongodb://localhost:27017"),
              "JAVA_HOME": java, "HADOOP_HOME": str(hadoop), "HIVE_HOME": str(hive), "PIG_HOME": str(pig),
              "HIVE_CONF_DIR": str(local / "conf"), "HADOOP_HEAPSIZE": "768"}
    for key, value in values.items():
        set_key(str(ROOT / ".env"), key, value)
        os.environ[key] = value
    (ROOT / ".env").chmod(0o600)
    info = subprocess.run([str(hive / "bin/schematool"), "-dbType", "derby", "-info"],
                          cwd=local, capture_output=True, text=True)
    if info.returncode:
        run([hive / "bin/schematool", "-dbType", "derby", "-initSchema"], cwd=local)
    (ROOT / "data").mkdir(exist_ok=True)
    print(f"Configured Hive local mode at {local}; saved .env (credentials preserved).")


def pg_config():
    return config.load_config(DEFAULT_CONFIG)["postgres"]


def pg_binary(name):
    installed = shutil.which(name)
    if installed:
        return Path(installed)
    candidates = sorted(Path('/usr/lib/postgresql').glob(f'*/bin/{name}'),
                        key=lambda p: int(p.parents[1].name), reverse=True)
    if not candidates:
        raise RuntimeError(f'PostgreSQL executable {name} is missing. Install postgresql first.')
    return candidates[0]


def start_private_postgres(cfg):
    """Use an ordinary user's own cluster; leave system databases independent."""
    if cfg['host'] not in ('localhost', '127.0.0.1'):
        raise RuntimeError('PG_MANAGED=1 requires a local PG_HOST')
    data = WORK / 'postgres'
    WORK.mkdir(exist_ok=True)
    if not postgres_ready():
        if not (data / 'PG_VERSION').exists():
            with tempfile.NamedTemporaryFile(mode='w', dir=WORK, prefix='pg-init-') as password:
                password.write(cfg['password'] + '\n')
                password.flush()
                run([pg_binary('initdb'), '-D', data, '-U', cfg['user'],
                     '--auth=scram-sha-256', f'--pwfile={password.name}', '--encoding=UTF8', '--locale=C'])
        sockets = WORK / 'postgres-sockets'
        sockets.mkdir(mode=0o700, exist_ok=True)
        options = shlex.join(['-h', '127.0.0.1', '-p', str(cfg['port']), '-k', str(sockets)])
        run([pg_binary('pg_ctl'), '-D', data, '-l', data / 'server.log', '-o', options, '-w', 'start'])
    admin = {**cfg, 'dbname': 'postgres'}
    conn = psycopg2.connect(connect_timeout=5, **admin)
    try:
        conn.autocommit = True
        with conn.cursor() as cur:
            cur.execute('SELECT 1 FROM pg_database WHERE datname=%s', (cfg['dbname'],))
            if not cur.fetchone():
                cur.execute(sql.SQL('CREATE DATABASE {} OWNER {}').format(
                    sql.Identifier(cfg['dbname']), sql.Identifier(cfg['user'])))
    finally:
        conn.close()


def stop():
    if os.environ.get('PG_MANAGED') != '1':
        raise RuntimeError('This folder uses an external PostgreSQL service; manage it with its service tools.')
    data = WORK / 'postgres'
    if (data / 'postmaster.pid').exists():
        run([pg_binary('pg_ctl'), '-D', data, '-m', 'fast', '-w', 'stop'])
    print('Project PostgreSQL stopped.')


def postgres_ready():
    cfg = pg_config()
    return subprocess.run(["pg_isready", "-h", str(cfg["host"]), "-p", str(cfg["port"])],
                          stdout=subprocess.DEVNULL).returncode == 0


def mongo_ready():
    try:
        with MongoClient(os.environ.get("MONGO_URI", "mongodb://localhost:27017"),
                         serverSelectionTimeoutMS=1500) as c:
            c.admin.command("ping")
        return True
    except Exception:
        return False


def start():
    hive = configured_beeline().parent.parent
    hadoop = Path(os.environ.get("HADOOP_HOME", ""))
    ensure_hive_jars(hive, hadoop)
    cfg = pg_config()
    if os.environ.get('PG_MANAGED') == '1':
        start_private_postgres(cfg)
    if not postgres_ready():
        if cfg["host"] not in ("localhost", "127.0.0.1") or str(cfg["port"]) != "5432":
            raise RuntimeError("Configured PostgreSQL is unavailable; start that server first.")
        run(["sudo", "service", "postgresql", "start"])
    try:
        psycopg2.connect(connect_timeout=5, **cfg).close()
    except psycopg2.OperationalError:
        if cfg["host"] not in ("localhost", "127.0.0.1"):
            raise
        # Hex is carried on stdin so quotes, backslashes and newlines in a
        # password cannot change psql's command syntax or appear in argv.
        sql = (f"\\set pg_pass_hex '{cfg['password'].encode('utf-8').hex()}'\n"
               "SELECT format('CREATE ROLE %I LOGIN PASSWORD %L', :'pg_user', "
               "convert_from(decode(:'pg_pass_hex','hex'),'UTF8')) "
               "WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname=:'pg_user')\\gexec\n"
               "SELECT format('CREATE DATABASE %I OWNER %I', :'pg_db', :'pg_user') "
               "WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname=:'pg_db')\\gexec\n")
        run(["sudo", "-u", "postgres", "psql", "-X", "-p", str(cfg["port"]), "-v", "ON_ERROR_STOP=1",
             "-v", f"pg_user={cfg['user']}",
             "-v", f"pg_db={cfg['dbname']}"], input=sql, text=True)
    with psycopg2.connect(connect_timeout=5, **cfg) as conn, conn.cursor() as cur:
        cur.execute(SCHEMA.read_text())
    if not mongo_ready():
        if os.environ.get("MONGO_URI", "mongodb://localhost:27017") not in (
                "mongodb://localhost:27017", "mongodb://127.0.0.1:27017"):
            raise RuntimeError("Configured MongoDB is unavailable; start that server first.")
        data = WORK / "mongo"
        data.mkdir(parents=True, exist_ok=True)
        run(["mongod", "--dbpath", data, "--logpath", data / "mongod.log", "--fork",
             "--bind_ip", "127.0.0.1", "--port", "27017", "--wiredTigerCacheSizeGB", "0.25"])
    check()


def configured_beeline():
    hive = Path(os.environ.get("HIVE_HOME", "")) / "bin/beeline"
    conf = Path(os.environ.get("HIVE_CONF_DIR", "")) / "hive-site.xml"
    if not hive.is_file() or not conf.is_file():
        raise RuntimeError("Hive is not configured. Run bash scripts/setup_wsl.sh --skip-system.")
    return hive


def cleanup():
    from nasa_etl.pipelines.mongo_pipeline import cleanup_orphans
    cleanup_orphans(config.load_config(DEFAULT_CONFIG, engine="mongo", exclude=("postgres",)))


def check():
    with psycopg2.connect(connect_timeout=5, **pg_config()) as conn, conn.cursor() as cur:
        cur.execute("SELECT version()")
        print("PostgreSQL:", cur.fetchone()[0].split(",")[0])
    with MongoClient(os.environ.get("MONGO_URI", "mongodb://localhost:27017"),
                     serverSelectionTimeoutMS=5000) as c:
        print("MongoDB:", c.server_info()["version"])
    print("Hive:", configured_beeline(), "(use validation to execute real Hive queries)")


def build():
    """Rebuild the Java loader/job jar after editing java/ (no downloads)."""
    build_java(os.environ["HADOOP_HOME"], os.environ["PIG_HOME"], os.environ["JAVA_HOME"])


def baseline_jar(tag="phase2-final"):
    """Build the Phase 2 MapReduce jar (before the E4 optimisations) from git tag `tag` into
    work/baseline-jar/, the baseline of scripts/mr_opt_bench.py."""
    import tempfile
    out = WORK / "baseline-jar"
    out.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory() as tmp:
        archive = subprocess.run(["git", "archive", tag, "java"], cwd=ROOT, capture_output=True, check=True).stdout
        subprocess.run(["tar", "-x", "-C", tmp], input=archive, check=True)
        build_java(os.environ["HADOOP_HOME"], os.environ["PIG_HOME"], os.environ["JAVA_HOME"],
                   Path(tmp) / "java", out / "nasa-etl-hadoop-baseline.jar")


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("action", choices=("configure", "build", "baseline-jar", "start", "check", "stop", "cleanup"))
    try:
        globals()[ap.parse_args().action.replace("-", "_")]()
    except Exception as exc:
        raise SystemExit(str(exc)) from exc
