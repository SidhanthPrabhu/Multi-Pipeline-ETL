#!/usr/bin/env bash
# One entry point for the whole project and the demo video.
#   bash run.sh                 the application: menus for everything (run, reports, compare, demo parts)
#   bash run.sh demo            the presenter menu (P1..P4 segments)
#   bash run.sh setup           install/configure everything (first time only)
#   bash run.sh p1 .. p4        run presenter P1..P4's part of the demo, step by step (anyone can run any part)
#   bash run.sh all             every part in order (+ all-hands)
#   bash run.sh shell           a terminal with Java 8, the virtualenv and the services ready
#   bash run.sh help            all commands
# It sets up Java 8, the Hadoop config, the virtualenv and the databases itself, so you never
# have to source or export anything by hand (and your ~/.bashrc is left alone unless you ask).
set -uo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

# Windows (WSL) and paths with spaces: work in a copy under the Linux home directory.
# The copy lives in its own folder (default ~/nasa-etl-run, override with NASA_RUN_DIR), is refreshed
# automatically whenever this folder's files change, and is never written into unless run.sh created it.
if [ "${NASA_NO_COPY:-0}" != 1 ]; then
  case "$ROOT" in
    /mnt/*|*" "*)
      dest="${NASA_RUN_DIR:-$HOME/nasa-etl-run}"
      marker="$dest/.nasa-run-copy"
      stamp=$(cd "$ROOT" && find . -type f -not -path './.venv/*' -not -path './work/*' -not -path './.git/*' -not -name .env -print0 \
              | sort -z | xargs -0 sha256sum | sha256sum | cut -d' ' -f1)
      if [ -e "$dest" ] && [ ! -f "$marker" ] && [ -n "$(ls -A "$dest" 2>/dev/null)" ]; then
        echo "$dest exists and was not created by run.sh; refusing to overwrite it. Set NASA_RUN_DIR to another folder." >&2
        exit 1
      fi
      if [ ! -f "$marker" ] || [ "$(cat "$marker")" != "$stamp" ]; then
        echo "This folder is on a Windows drive or has a space in its path; Hive and the Linux tools need a plain Linux path."
        echo "Copying the project to $dest (your virtualenv, work files, downloaded logs and .env there are kept) ..."
        mkdir -p "$dest"
        find "$dest" -mindepth 1 -maxdepth 1 ! -name .venv ! -name work ! -name data ! -name .env ! -name .nasa-run-copy -exec rm -rf {} +
        (cd "$ROOT" && tar --exclude=.venv --exclude=work --exclude=.env --exclude=.git -cf - .) | (cd "$dest" && tar -xf -)
        find "$dest" \( -name '*.sh' -o -name '*.awk' -o -name '*.hql' -o -name '*.pig' \) -exec sed -i 's/\r$//' {} + 2>/dev/null
        chmod +x "$dest/run.sh" "$dest"/demo/*.sh "$dest"/scripts/*.sh 2>/dev/null
        printf '%s' "$stamp" > "$marker"
      fi
      exec bash "$dest/run.sh" "$@"
      ;;
  esac
fi
cd "$ROOT" || exit 1
# shellcheck disable=SC1091
source "$ROOT/demo/lib.sh"

usage() {
cat <<TXT
Usage: bash run.sh [command]

  (no command)            open the application: every action is chosen from menus
  demo                    the presenter menu (P1..P4 segments)

First time on a machine
  setup [--skip-system]   install tools (apt, needs sudo), create the virtualenv, download Hive/Pig/Hadoop and the NASA logs,
                          build the Java jar, start the databases. Use --skip-system if the tools are already installed.
  check                   preflight: tools, Java 8, services, data, one-line verdicts
  ui                      the same application in the browser: http://localhost:8765

Demo: four parts, P1 to P4 (each step waits for Enter so you can talk; every part runs on its own, on any machine)
  p1                      P1  intro, architecture, data facts, design and equivalence strategy
  p2                      P2  live demo: pipeline menu (Pig), MapReduce, compare
  p3                      P3  PostgreSQL schema, MongoDB, Hive, rows in PostgreSQL, four-way compare, reporter
  p4                      P4  full-dataset results, runtime tables, the PDF report
  lessons                 all members: comparison and lessons learned
  live [P1..P4]           the required live flow in one go: menu, run, PostgreSQL rows, report (name card shows the presenter)
  video                   recording checklist: camera, names, order, what the statement requires
  all                     P1..P4 and lessons in order
  rehearse                all parts without waiting (about 15 minutes): proves the demo works before recording
  shell                   a prepared terminal for typing commands live (Java 8, venv, services running)

Other
  test                    offline test suite (seconds)
  status                  show running services and the newest runs
  open FILE               open a file (PDF) with the desktop viewer
  install-alias           add an 'nasa' alias to ~/.bashrc (does NOT change Java for your other work)
  uninstall-alias         remove that alias
TXT
}

run_segment() {
  local f
  case "${1,,}" in
    1|p1) f=p1_intro_design.sh ;; 2|p2) f=p2_pig_mapreduce.sh ;; 3|p3) f=p3_mongo_hive_postgres.sh ;;
    4|p4) f=p4_results.sh ;; lessons) f=all_hands.sh ;; live) f=live_core.sh ;;
    *) echo "Choose p1, p2, p3, p4 or lessons."; return 2 ;;
  esac
  bash "$ROOT/demo/$f"
}

cmd_setup() {
  local skip=""
  [ "${1:-}" = "--skip-system" ] && skip="--skip-system"
  [ "$(uname -s)" = Linux ] || { echo "Run this inside Linux/WSL (on Windows: run.cmd)."; return 1; }
  if [ -z "$skip" ] && ! command -v apt-get >/dev/null 2>&1; then skip="--skip-system"; fi
  if [ -z "$skip" ] && [ -r /etc/os-release ]; then
    . /etc/os-release
    case "${VERSION_CODENAME:-}" in jammy|noble) ;; *) echo "Ubuntu $VERSION_CODENAME is not covered by the apt installer; using --skip-system (install JDK 8, PostgreSQL, MongoDB and Python 3.11+ yourself)."; skip="--skip-system" ;; esac
  fi
  # shellcheck disable=SC1091
  source "$ROOT/scripts/env.sh" 2>/dev/null || true
  bash "$ROOT/scripts/setup_wsl.sh" $skip || return 1
  ensure_env || return 1
  python -m nasa_etl.download_data || return 1
  echo; echo "${GR}Setup complete.${RS} Next: bash run.sh check"
}

cmd_check() {
  local ok=1 line
  pass() { printf '  %sPASS%s %s\n' "$GR" "$RS" "$1"; }
  fail() { printf '  %sFAIL%s %s\n' "$RD" "$RS" "$1"; ok=0; }
  echo "Preflight:"
  python3 -c 'import sys; sys.exit(0 if sys.version_info >= (3,11,4) else 1)' && pass "Python $(python3 --version 2>&1 | cut -d' ' -f2)" || fail "Python 3.11.4+ needed"
  if ensure_env 2>/dev/null; then
    pass "Java: $(java -version 2>&1 | head -1)"
    [ -n "${HADOOP_HOME:-}" ] && [ -x "$HADOOP_HOME/bin/hadoop" ] && pass "Hadoop: $HADOOP_HOME" || fail "Hadoop not found (bash run.sh setup)"
    [ -f work/build/nasa-etl-hadoop.jar ] && pass "Java jar built" || fail "jar missing (python scripts/manage.py build)"
    grep -q '^PIG_HOME=' .env 2>/dev/null && pass "Pig configured" || fail "Pig not configured (bash run.sh setup)"
    grep -q '^HIVE_HOME=' .env 2>/dev/null && pass "Hive configured" || fail "Hive not configured (bash run.sh setup)"
    command -v mongod >/dev/null && pass "mongod found" || fail "mongod not found"
    ls /usr/lib/postgresql/*/bin/initdb >/dev/null 2>&1 && pass "PostgreSQL server binaries" || fail "PostgreSQL not installed"
    if python scripts/manage.py start >/dev/null 2>&1; then pass "PostgreSQL and MongoDB running"; else fail "services did not start"; fi
    python -m nasa_etl.download_data --check >/dev/null 2>&1 && pass "NASA logs present, checksums verified" || fail "NASA logs missing (python -m nasa_etl.download_data)"
    python -m unittest discover >/dev/null 2>&1 && pass "offline tests pass" || fail "offline tests fail (bash run.sh test)"
  else
    fail "environment not ready: bash run.sh setup"
  fi
  [ "$ok" = 1 ] && echo "${GR}Ready to record.${RS}" || { echo "${RD}Fix the FAIL lines first.${RS}"; return 1; }
}

cmd_shell() {
  ensure_env && ensure_services || return 1
  local rc; rc=$(mktemp)
  cat > "$rc" <<RC
[ -f ~/.bashrc ] && . ~/.bashrc
source "$ROOT/scripts/env.sh" >/dev/null
source "$ROOT/.venv/bin/activate"
cd "$ROOT"
PS1='\[\e[32m\](nasa)\[\e[0m\] \w \$ '
echo "Ready: Java 8, virtualenv and databases are set up. Type 'exit' to leave."
RC
  bash --rcfile "$rc" -i
  rm -f "$rc"
}

cmd_status() {
  ensure_env && ensure_services || return 1
  demo_psql -c "select run_id, pipeline_name, batch_size_config, non_empty_batches, total_processed_records, runtime_seconds, final_seconds, status from runs order by run_id desc limit 8"
}

cmd_open() {
  local f="${1:-}"
  [ -e "$f" ] || { echo "No such file: $f"; return 1; }
  if grep -qi microsoft /proc/version 2>/dev/null; then
    if command -v wslview >/dev/null 2>&1; then wslview "$f"; else explorer.exe "$(wslpath -w "$(readlink -f "$f")")" || true; fi
  elif command -v xdg-open >/dev/null 2>&1; then xdg-open "$f" >/dev/null 2>&1 &
  else echo "Open $f with a PDF viewer."; fi
}

MARK_BEGIN="# >>> nasa-etl alias (added by run.sh) >>>"
MARK_END="# <<< nasa-etl alias <<<"
cmd_install_alias() {
  grep -qF "$MARK_BEGIN" "$HOME/.bashrc" 2>/dev/null && { echo "Alias already installed."; return 0; }
  printf '\n%s\nalias nasa=%q\n%s\n' "$MARK_BEGIN" "bash $ROOT/run.sh" "$MARK_END" >> "$HOME/.bashrc"
  echo "Added to ~/.bashrc. Open a new terminal, then type: nasa p3   (or: nasa shell)"
  echo "Java 8 is NOT forced on your other terminals: nasa selects it only for its own commands."
}
cmd_uninstall_alias() {
  [ -f "$HOME/.bashrc" ] || return 0
  sed -i "\|$MARK_BEGIN|,\|$MARK_END|d" "$HOME/.bashrc" && echo "Alias removed."
}

cmd_video() {
  cat <<TXT
${B}Recording checklist (project statement, video section)${RS}
  [ ] Everyone's webcam is ON for the whole recording, and every member's name is visible (Meet/Zoom display name, plus the
      name card each part prints; set the four names in demo/team.conf first)
  [ ] Every member speaks (four parts, then the all-hands lessons segment)
  [ ] LIVE demo of the tool, not slides: pipeline menu, at least one run, results, rows in PostgreSQL, reporter output
      with runtime and batch statistics   (bash run.sh live  shows exactly these in about 4 minutes)
  [ ] Terminal font large; no .env or password on screen; close other windows and notifications
  [ ] Order: p1 -> p2 -> p3 -> p4 -> lessons.  Each presenter runs:  bash run.sh pN
  [ ] Rehearse once without recording:  bash run.sh rehearse   (about 15 minutes), then check:  bash run.sh check
  Script with natural wording for every part: docs/VIDEO_SCRIPT_P1_P4.md
TXT
}

cmd_rehearse() {
  ensure_env && ensure_services || return 1
  export DEMO_AUTO=1
  for p in p1 p2 p3 p4 live lessons; do run_segment "$p" < /dev/null || { echo "${RD}Part $p failed${RS}"; return 1; }; done
  echo "${GR}Rehearsal finished: every part ran.${RS}"
}

cmd_app() {
  ensure_env && ensure_services || return 1
  python -m nasa_etl
}

menu() {
  while true; do
    cat <<TXT

${B}NASA Log ETL - demo menu${RS}
  1) P1  Intro, architecture, design and equivalence
  2) P2  Live demo: Pig (menu) + MapReduce + compare
  3) P3  PostgreSQL, MongoDB, Hive, comparison and reporter
  4) P4  Results and runtime comparison
  L) All members: comparison and lessons
  A) Everything in order
  S) Prepared terminal (shell)    C) Preflight check    T) Tests    Q) Quit
TXT
    read -r -p "Choose: " c || return 0
    case "$c" in
      [1-4]) run_segment "$c" ;; [Ll]) run_segment lessons ;; [Aa]) for p in p1 p2 p3 p4 lessons; do run_segment "$p"; done ;;
      [Ss]) cmd_shell ;; [Cc]) cmd_check ;; [Tt]) ensure_env && python -m unittest discover ;; [Qq]) return 0 ;;
    esac
  done
}

case "${1:-app}" in
  app) cmd_app ;;
  ui|web) ensure_env && ensure_services && python -m nasa_etl.web "${@:2}" ;;
  demo|menu) menu ;;
  setup) shift; cmd_setup "${1:-}" ;;
  check) cmd_check ;;
  p1|p2|p3|p4|P1|P2|P3|P4) run_segment "$1" ;;
  person) run_segment "${2:-}" ;;
  lessons) run_segment lessons ;;
  live) bash "$ROOT/demo/live_core.sh" "${2:-P2}" ;;
  video) cmd_video ;;
  all) for p in p1 p2 p3 p4 lessons; do run_segment "$p"; done ;;
  rehearse) cmd_rehearse ;;
  shell) cmd_shell ;;
  status) cmd_status ;;
  test) ensure_env && python -m unittest discover -v ;;
  open) cmd_open "${2:-}" ;;
  install-alias) cmd_install_alias ;;
  uninstall-alias) cmd_uninstall_alias ;;
  help|-h|--help) usage ;;
  *) usage; exit 2 ;;
esac
