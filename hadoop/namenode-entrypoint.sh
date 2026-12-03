#!/usr/bin/env bash
# Идемпотентный старт NameNode: форматируем хранилище только при первом запуске.
set -euo pipefail

NAME_DIR="$(hdfs getconf -confKey dfs.namenode.name.dir)"
NAME_DIR="${NAME_DIR#file://}"
NAME_DIR="${NAME_DIR%%,*}"

if [ ! -f "${NAME_DIR}/current/VERSION" ]; then
  echo "[namenode] empty name dir ${NAME_DIR}: formatting"
  hdfs namenode -format -force -nonInteractive
else
  echo "[namenode] existing metadata found in ${NAME_DIR}: skipping format"
fi

exec hdfs namenode
