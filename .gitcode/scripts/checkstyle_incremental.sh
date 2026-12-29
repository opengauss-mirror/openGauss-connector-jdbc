#!/usr/bin/env bash
# 增量 Checkstyle：只检查本次变更的 .java 文件，避免对历史遗留代码全量检查。
# 由 pre-commit 通过 pass_filenames: true 传入匹配 files: \.java$ 的文件路径（相对仓库根目录）。
set -euo pipefail

files=()
for f in "$@"; do
  case "$f" in
    *.java)
      case "$f" in
        */target/*) : ;;
        *) files+=("$f") ;;
      esac
      ;;
  esac
done

if [ ${#files[@]} -eq 0 ]; then
  echo "No .java files to check; skip checkstyle."
  exit 0
fi

# 将仓库根相对路径转换为相对 pgjdbc 源码目录的路径，供 maven-checkstyle-plugin 的 includes 使用
incs=()
for f in "${files[@]}"; do
  case "$f" in
    pgjdbc/src/main/java/*) incs+=("${f#pgjdbc/src/main/java/}") ;;
    pgjdbc/src/test/java/*) incs+=("${f#pgjdbc/src/test/java/}") ;;
    *) incs+=("$f") ;;
  esac
done

inc_str=$(IFS=,; echo "${incs[*]}")

echo "Incremental checkstyle on:"
printf '  - %s\n' "${files[@]}"

mvn -pl pgjdbc checkstyle:check -q -Dcheckstyle.includes="$inc_str"
