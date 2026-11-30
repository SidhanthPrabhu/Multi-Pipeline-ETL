# Source this file (do not execute it): selects Java 8 and the project's Hadoop configuration.
# run.sh and demo/*.sh source it for you; you only need it for manual commands.
# Optional overrides: NASA_JAVA8 (JDK 8 dir), NASA_HADOOP_HOME (Hadoop 3.3.6 dir), NASA_EXTRA_PATH (extra bin dirs).
_nasa_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
_nasa_first_dir() { for d in "$@"; do [ -d "$d" ] && { printf '%s' "$d"; return 0; }; done; return 1; }

# --- Java 8 (a JDK with javac) ---
_nasa_java8="${NASA_JAVA8:-$(_nasa_first_dir /usr/lib/jvm/java-8-openjdk-* "$HOME"/bigdata-tools/jdk8* "$_nasa_root"/work/tools/jdk8* 2>/dev/null)}"
if [ -z "$_nasa_java8" ] || [ ! -x "$_nasa_java8/bin/javac" ]; then
    echo "env.sh: Java 8 JDK (with javac) not found. Install openjdk-8-jdk-headless or set NASA_JAVA8." >&2
    unset _nasa_java8; return 1 2>/dev/null || exit 1
fi

# --- Hadoop 3.3.6: override, then .env, then the project download, then common locations ---
_nasa_envhome=""
[ -f "$_nasa_root/.env" ] && _nasa_envhome="$(sed -n "s/^HADOOP_HOME=['\"]\{0,1\}\([^'\"]*\)['\"]\{0,1\}$/\1/p" "$_nasa_root/.env" | head -1)"
export HADOOP_HOME="${NASA_HADOOP_HOME:-$(_nasa_first_dir "$_nasa_envhome" "$_nasa_root/work/tools/hadoop-3.3.6" "$HOME/bigdata-tools/hadoop-3.3.6" "$HOME/apps/hadoop-3.3.6" 2>/dev/null)}"

# --- MongoDB: add a downloaded install when mongod is not already on PATH ---
if [ -z "${NASA_EXTRA_PATH:-}" ] && ! command -v mongod >/dev/null 2>&1; then
    NASA_EXTRA_PATH="$(_nasa_first_dir "$HOME"/bigdata-tools/mongodb-*/bin 2>/dev/null)"
    for d in "$HOME"/bigdata-tools/mongosh-*/bin; do [ -d "$d" ] && NASA_EXTRA_PATH="${NASA_EXTRA_PATH:+$NASA_EXTRA_PATH:}$d"; done
    export NASA_EXTRA_PATH
fi

# Rebuild PATH without jdk11/Hadoop entries from ~/.bashrc; Java 8 and Hadoop first.
_nasa_path=$(printf '%s' "$PATH" | tr ':' '\n' | grep -v -e '/jdk11/bin$' -e '/hadoop-[0-9.]*/bin$' -e '/hadoop-[0-9.]*/sbin$' | paste -sd: -)
export JAVA_HOME="$_nasa_java8"
export PATH="$JAVA_HOME/bin${HADOOP_HOME:+:$HADOOP_HOME/bin}:$_nasa_path${NASA_EXTRA_PATH:+:$NASA_EXTRA_PATH}"

# Project-owned local-mode Hadoop conf. REQUIRED: hadoop-env.sh in some Hadoop installs hard-codes JAVA_HOME=jdk11.
export HADOOP_CONF_DIR="$_nasa_root/work/hadoop-conf"
if [ -n "$HADOOP_HOME" ] && [ ! -f "$HADOOP_CONF_DIR/core-site.xml" ]; then
    mkdir -p "$HADOOP_CONF_DIR" "$_nasa_root/work/hadoop-tmp"
    cat > "$HADOOP_CONF_DIR/core-site.xml" <<XML
<?xml version="1.0"?>
<configuration>
  <property><name>fs.defaultFS</name><value>file:///</value></property>
  <property><name>hadoop.tmp.dir</name><value>$_nasa_root/work/hadoop-tmp</value></property>
</configuration>
XML
    cat > "$HADOOP_CONF_DIR/mapred-site.xml" <<'XML'
<?xml version="1.0"?>
<configuration>
  <property><name>mapreduce.framework.name</name><value>local</value></property>
</configuration>
XML
    cp "$HADOOP_HOME/etc/hadoop/log4j.properties" "$HADOOP_CONF_DIR/" 2>/dev/null || true
fi
unset HIVE_HOME PIG_HOME HIVE_CONF_DIR   # manage.py configure writes these into .env
unset _nasa_java8 _nasa_path _nasa_root _nasa_envhome
unset -f _nasa_first_dir
echo "env.sh: $(java -version 2>&1 | head -1) | HADOOP_HOME=${HADOOP_HOME:-<none yet; setup downloads it>}"
