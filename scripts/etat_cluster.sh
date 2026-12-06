#!/usr/bin/env bash
# État du cluster avant une exécution du pipeline (lot 8, BG-60).
# Procédures associées : docs/runbook.md (partie 4, et partie 5 pour chaque alerte)
#
# Usage, depuis PowerShell à la racine du dépôt :
#   docker compose exec spark-client bash scripts/etat_cluster.sh
#
# Chaque contrôle affiche [OK] ou [ALERTE] avec le renvoi vers la fiche réflexe du runbook.
# Code retour 0 si tout est OK, 1 s'il y a au moins une alerte : le script peut donc
# précéder un job (bash scripts/etat_cluster.sh && spark-submit ...).

set -uo pipefail

DATANODES_ATTENDUS=3
NODEMANAGERS_ATTENDUS=2
SEUIL_QUOTA_PCT=10           # alerte s'il reste moins de 10 % d'un quota
ALERTES=0

ok()     { echo "  [OK]     $1"; }
alerte() { echo "  [ALERTE] $1  ->  runbook, fiche $2"; ALERTES=$((ALERTES + 1)); }
etape()  { echo; echo "== $1"; }

echo "État du cluster GlobalTech, $(TZ=Europe/Paris date '+%Y-%m-%d %H:%M') (heure de Paris)"

# ------------------------------------------------------------------------------ HDFS
etape "HDFS"
RAPPORT=$(hdfs dfsadmin -report 2>/dev/null)
VIVANTS=$(echo "${RAPPORT}" | sed -n 's/^Live datanodes (\([0-9]*\)).*/\1/p' | head -1)
MORTS=$(echo "${RAPPORT}" | sed -n 's/^Dead datanodes (\([0-9]*\)).*/\1/p' | head -1)
if [ -z "${VIVANTS}" ]; then
  alerte "NameNode injoignable (hdfs dfsadmin -report sans réponse)" "5.1"
else
  if [ "${VIVANTS}" -ge "${DATANODES_ATTENDUS}" ] && [ "${MORTS:-0}" -eq 0 ]; then
    ok "DataNodes vivants : ${VIVANTS}/${DATANODES_ATTENDUS}, morts : ${MORTS:-0}"
  else
    alerte "DataNodes vivants : ${VIVANTS}/${DATANODES_ATTENDUS}, morts : ${MORTS:-0}" "5.2"
  fi
fi

if hdfs dfsadmin -safemode get 2>/dev/null | grep -q "OFF"; then
  ok "NameNode hors du mode sans échec (safemode OFF)"
else
  alerte "NameNode en mode sans échec : HDFS en lecture seule" "5.1"
fi

FSCK=$(hdfs fsck / 2>/dev/null)
statut=$(echo "${FSCK}" | sed -n 's/.*Status: \([A-Z]*\).*/\1/p' | head -1)
sous=$(echo "${FSCK}" | sed -n 's/.*Under-replicated blocks:[[:space:]]*\([0-9]*\).*/\1/p' | head -1)
manquants=$(echo "${FSCK}" | sed -n 's/^[[:space:]]*Missing blocks:[[:space:]]*\([0-9]*\).*/\1/p' | head -1)
corrompus=$(echo "${FSCK}" | sed -n 's/^[[:space:]]*Corrupt blocks:[[:space:]]*\([0-9]*\).*/\1/p' | head -1)
if [ "${statut}" = "HEALTHY" ] && [ "${manquants:-0}" -eq 0 ] && [ "${corrompus:-0}" -eq 0 ]; then
  ok "fsck : ${statut}, 0 bloc manquant, 0 bloc corrompu"
else
  alerte "fsck : ${statut:-?}, blocs manquants ${manquants:-?}, corrompus ${corrompus:-?}" "5.2"
fi
if [ "${sous:-0}" -eq 0 ]; then
  ok "Aucun bloc sous-répliqué"
else
  alerte "${sous} bloc(s) sous-répliqué(s)" "5.2"
  # Quels fichiers, et combien de copies ils demandent : un fichier qui demande plus de copies
  # qu'il n'y a de DataNodes (ex. 10, valeur par défaut des fichiers de soumission MapReduce)
  # restera sous-répliqué pour toujours, même avec les 3 DataNodes en marche.
  hdfs fsck / -files -blocks 2>/dev/null | grep "Under replicated" | head -5 | while read -r fichier _; do
    cible=$(hdfs fsck "${fichier}" -files -blocks 2>/dev/null | sed -n 's/.*Target Replicas is \([0-9]*\).*/\1/p' | head -1)
    if [ -n "${cible}" ] && [ "${cible}" -gt "${DATANODES_ATTENDUS}" ]; then
      echo "           ${fichier} : demande ${cible} copies pour ${DATANODES_ATTENDUS} DataNodes -> hdfs dfs -setrep ${DATANODES_ATTENDUS} ${fichier}"
    else
      echo "           ${fichier} : ${cible:-?} copies demandées, il en manque (si l'alerte persiste avec ${DATANODES_ATTENDUS} DataNodes vivants : fiche 5.2, fichier écrit pendant une panne)"
    fi
  done
fi

# ---------------------------------------------------------------------------- Quotas
etape "Quotas (BG-26)"
# Colonnes de « hdfs dfs -count -q » : QUOTA REM_QUOTA SPACE_QUOTA REM_SPACE_QUOTA DIRS FILES CONTENT PATH
while read -r quota reste quota_esp reste_esp _ _ _ chemin; do
  [ -z "${chemin:-}" ] && continue
  if [ "${quota}" != "none" ]; then
    pct=$(( reste * 100 / quota ))
    if [ "${pct}" -ge "${SEUIL_QUOTA_PCT}" ]; then ok "${chemin} : ${reste} noms libres sur ${quota} (${pct} %)"
    else alerte "${chemin} : plus que ${reste} noms libres sur ${quota} (${pct} %)" "5.3"; fi
  fi
  if [ "${quota_esp}" != "none" ]; then
    pct=$(( reste_esp * 100 / quota_esp ))
    if [ "${pct}" -ge "${SEUIL_QUOTA_PCT}" ]; then ok "${chemin} : $(( reste_esp / 1048576 )) Mo libres sur $(( quota_esp / 1048576 )) Mo (${pct} %)"
    else alerte "${chemin} : plus que $(( reste_esp / 1048576 )) Mo libres sur $(( quota_esp / 1048576 )) Mo (${pct} %)" "5.3"; fi
  fi
done < <(hdfs dfs -count -q /data/bronze /data/landing/capteurs /data/landing/batch 2>/dev/null)

# ------------------------------------------------------------------------------ YARN
etape "YARN"
NOEUDS=$(yarn node -list 2>/dev/null | sed -n 's/.*Total Nodes:\([0-9]*\).*/\1/p' | head -1)
if [ "${NOEUDS:-0}" -ge "${NODEMANAGERS_ATTENDUS}" ]; then
  ok "NodeManagers actifs : ${NOEUDS}/${NODEMANAGERS_ATTENDUS}"
else
  alerte "NodeManagers actifs : ${NOEUDS:-0}/${NODEMANAGERS_ATTENDUS}" "5.6"
fi
EN_COURS=$(yarn application -list -appStates RUNNING,ACCEPTED 2>/dev/null | grep -c '^application_' || true)
if [ "${EN_COURS}" -eq 0 ]; then
  ok "Aucune application YARN en cours ou en attente"
else
  alerte "${EN_COURS} application(s) YARN en cours ou en attente : un nouveau job attendrait des ressources" "5.6"
  yarn application -list -appStates RUNNING,ACCEPTED 2>/dev/null | grep '^application_' | awk '{print "           " $1, $2, $6}'
fi
ECHECS=$(yarn application -list -appStates FAILED,KILLED 2>/dev/null | grep '^application_' || true)
if [ -z "${ECHECS}" ]; then
  ok "Aucune application YARN en échec depuis le démarrage du ResourceManager"
else
  echo "  [INFO]   applications en échec depuis le démarrage du ResourceManager (à expliquer si récentes) :"
  echo "${ECHECS}" | awk '{print "           " $1, $2, $6, $7}' | tail -5
fi

# ----------------------------------------------------------------------------- Audit
etape "Dernières exécutions (table d'audit /data/audit/runs)"
if hdfs dfs -test -d /data/audit/runs 2>/dev/null && [ "$(hdfs dfs -count /data/audit/runs 2>/dev/null | awk '{print $2}')" -gt 0 ]; then
  spark-sql --master "local[1]" --conf spark.eventLog.enabled=false --conf spark.ui.enabled=false -S -e "
    SELECT job, statut, date_format(debut, 'yyyy-MM-dd HH:mm') AS debut_paris,
           round(duree_s, 1) AS duree_s, lignes_lues, lignes_ecrites
    FROM parquet.\`/data/audit/runs\` ORDER BY debut DESC LIMIT 5" 2>/dev/null | sed 's/^/           /'
  DERNIER=$(spark-sql --master "local[1]" --conf spark.eventLog.enabled=false --conf spark.ui.enabled=false -S -e "
    SELECT statut FROM parquet.\`/data/audit/runs\` ORDER BY debut DESC LIMIT 1" 2>/dev/null | tail -1)
  if [ "${DERNIER}" = "SUCCES" ]; then ok "Dernière exécution auditée : SUCCES"
  else alerte "Dernière exécution auditée : ${DERNIER:-illisible}" "5.4"; fi
else
  echo "  [INFO]   table d'audit encore vide (aucun job gold lancé sur ce cluster)"
fi

echo
if [ "${ALERTES}" -eq 0 ]; then
  echo "ÉTAT : OK, le pipeline peut être lancé."
  exit 0
fi
echo "ÉTAT : ${ALERTES} alerte(s). Traiter les fiches indiquées dans docs/runbook.md avant de lancer un job."
exit 1
