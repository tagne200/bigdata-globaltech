#!/usr/bin/env bash
# Preuve de la reprise après arrêt et de l'écriture idempotente du flux capteurs (BG-45).
#
# Trois passages sur les mêmes tables, comparés :
#   1. dépôt des 60 premiers fichiers, puis traitement ;
#   2. ARRÊT puis REPRISE : dépôt des 60 fichiers suivants, puis traitement. Le checkpoint
#      fait reprendre au lot suivant, sans relire les 60 premiers fichiers ;
#   3. PANNE SIMULÉE : on efface la validation du dernier lot de chaque requête
#      (<checkpoint>/commits/<n>), comme si le job s'était arrêté entre l'écriture et la
#      validation. Spark rejoue ce lot ; le sink Parquet le reconnaît et ne réécrit rien.
# Le flux est sans doublon si, après les passages 2 et 3, chaque table a exactement les mêmes
# comptages, et 0 doublon. Le résultat est écrit dans docs/preuves/BG-45-reprise-streaming.md.
#
# ATTENTION : repart de zéro (vide le landing capteurs, les checkpoints d'écriture et les
# tables capteurs_fenetres, alertes_capteurs et rejects/capteurs).
#
# Usage, depuis PowerShell à la racine du dépôt :
#   docker compose exec spark-client bash scripts/preuve_reprise_streaming.sh
#   docker compose exec spark-client bash scripts/preuve_reprise_streaming.sh data/J1/capteurs

set -euo pipefail
cd "$(dirname "$0")/.."

SOURCE="${1:-data/echantillon/J1/capteurs}"
LANDING=/data/landing/capteurs
CHECKPOINT=/checkpoints/capteurs/ecriture
RAPPORT=docs/preuves/BG-45-reprise-streaming.md
TEMP=$(mktemp -d)
mkdir -p docs/preuves

if [ ! -d "${SOURCE}" ]; then
  echo "Dossier introuvable : ${SOURCE}" >&2
  exit 1
fi
NB_FICHIERS=$(find "${SOURCE}" -maxdepth 1 -name '*.jsonl' | wc -l)
MOITIE=$(( NB_FICHIERS / 2 ))

traiter() {   # $1 = nom du passage
  echo "== Traitement (${1}) sur YARN"
  local debut
  debut=$(date +%s)
  spark-submit src/streaming/capteurs.py --disponible 2>&1 | tee "${TEMP}/${1}.log" \
    | grep -E "^(ECRITURE|WATERMARK|VERIFICATION)" || true
  echo "$(( $(date +%s) - debut ))" > "${TEMP}/${1}.duree"
  grep -o "VERIFICATION capteurs .*" "${TEMP}/${1}.log" | sed 's/^VERIFICATION capteurs //' \
    > "${TEMP}/${1}.verif"
  if [ ! -s "${TEMP}/${1}.verif" ]; then
    echo "Pas de ligne VERIFICATION : le job a échoué, voir ${TEMP}/${1}.log" >&2
    exit 1
  fi
}

valeur() {    # $1 = fichier .verif, $2 = clé
  tr ' ' '\n' < "$1" | grep "^$2=" | cut -d= -f2
}

echo "== Remise à zéro du landing, des checkpoints et des tables capteurs"
hdfs dfs -rm -r -f -skipTrash "${LANDING}/*" "${CHECKPOINT}" /data/gold/capteurs_fenetres \
  /data/gold/alertes_capteurs /data/rejects/capteurs >/dev/null
hdfs dfs -mkdir -p "${LANDING}"

echo "== Passage 1 : dépôt des ${MOITIE} premiers fichiers"
python3 tools/stream_replay.py --src "${SOURCE}" --hdfs-dest "${LANDING}" --speed 50 \
  --limit "${MOITIE}" >/dev/null
traiter passage1

echo "== Passage 2 : arrêt, puis reprise avec les $(( NB_FICHIERS - MOITIE )) fichiers suivants"
python3 tools/stream_replay.py --src "${SOURCE}" --hdfs-dest "${LANDING}" --speed 50 \
  --start-at "${MOITIE}" >/dev/null
traiter passage2

echo "== Passage 3 : panne simulée (validation du dernier lot effacée dans chaque checkpoint)"
LOTS_REJOUES=""
for REQUETE in fenetres alertes rejets; do
  DERNIER=$(hdfs dfs -ls -C "${CHECKPOINT}/${REQUETE}/commits" | xargs -n1 basename \
    | grep -E '^[0-9]+$' | sort -n | tail -1)
  hdfs dfs -rm -f -skipTrash "${CHECKPOINT}/${REQUETE}/commits/${DERNIER}" \
    "${CHECKPOINT}/${REQUETE}/commits/.${DERNIER}.crc" >/dev/null
  LOTS_REJOUES="${LOTS_REJOUES} ${REQUETE}=lot ${DERNIER}"
  echo "   ${REQUETE} : validation du lot ${DERNIER} effacée"
done
traiter passage3

# Verdict : passages 2 et 3 identiques, et aucun doublon nulle part
VERDICT="ÉCRITURE IDEMPOTENTE PROUVÉE : reprise sans perte ni doublon, lot rejoué sans effet"
CODE=0
if ! diff -q "${TEMP}/passage2.verif" "${TEMP}/passage3.verif" >/dev/null; then
  VERDICT="ÉCHEC : les comptages ont changé après le lot rejoué"
  CODE=1
fi
for P in passage1 passage2 passage3; do
  if tr ' ' '\n' < "${TEMP}/${P}.verif" | grep -E '^doublons_' | grep -qv '=0$'; then
    VERDICT="ÉCHEC : doublons détectés (${P})"
    CODE=1
  fi
done

{
  echo "# Preuve de la reprise et de l'écriture idempotente du flux capteurs (BG-45)"
  echo
  echo "- **Date** : $(TZ=Europe/Paris date '+%Y-%m-%d %H:%M') (heure de Paris)"
  echo "- **Commande** : \`bash scripts/preuve_reprise_streaming.sh ${SOURCE}\` (${NB_FICHIERS} fichiers, 3 passages de \`src/streaming/capteurs.py\` sur YARN)"
  echo "- **Panne simulée** : validation effacée pour${LOTS_REJOUES}"
  echo "- **Verdict** : **${VERDICT}**"
  echo
  echo "| Passage | Durée | Fenêtres | Alertes | Rejets | Doublons (fenêtres / alertes / rejets) |"
  echo "|---|---|---|---|---|---|"
  for P in passage1 passage2 passage3; do
    F="${TEMP}/${P}.verif"
    case "${P}" in
      passage1) LIBELLE="1. ${MOITIE} premiers fichiers" ;;
      passage2) LIBELLE="2. reprise après arrêt (+$(( NB_FICHIERS - MOITIE )) fichiers)" ;;
      passage3) LIBELLE="3. après la panne simulée (lot rejoué)" ;;
    esac
    echo "| ${LIBELLE} | $(cat "${TEMP}/${P}.duree") s | $(valeur "$F" fenetres) | $(valeur "$F" alertes) | $(valeur "$F" rejets) | $(valeur "$F" doublons_fenetres) / $(valeur "$F" doublons_alertes) / $(valeur "$F" doublons_rejets) |"
  done
  echo
  echo "Clés d'unicité vérifiées : une fenêtre par (capteur, début de fenêtre), une alerte par"
  echo "\`event_id\`, un rejet par (fichier source, ligne d'origine)."
  echo
  echo "Lecture : au passage 2, seuls les nouveaux fichiers sont lus (le checkpoint mémorise les"
  echo "fichiers déjà traités). Au passage 3, Spark rejoue le lot dont la validation a disparu ; le"
  echo "journal du sink (\`_spark_metadata\`) indique que ce lot est déjà écrit : rien n'est ajouté."
  echo "Les fenêtres des dernières minutes restent en attente tant qu'aucun événement plus récent"
  echo "ne fait avancer le watermark (mode append, voir docs/adr/005-streaming-capteurs.md)."
  echo
  echo "Journal d'écriture du passage 2 (reprise : seuls les lots des nouveaux fichiers) :"
  echo
  echo '```'
  grep -E "^(ECRITURE|WATERMARK)" "${TEMP}/passage2.log" || true
  echo '```'
  echo
  echo "Journal d'écriture du passage 3 (panne simulée) : Spark ré-exécute bien le lot dont la"
  echo "validation a été effacée (\`lots_executes\`), mais \`lignes_lues=0\` : le sink a reconnu le"
  echo "numéro du lot dans son journal et n'a même pas relu les données."
  echo
  echo '```'
  grep -E "^ECRITURE" "${TEMP}/passage3.log" || true
  echo '```'
} > "${RAPPORT}"

echo
echo "${VERDICT}"
echo "Preuve écrite dans ${RAPPORT}"
exit "${CODE}"
