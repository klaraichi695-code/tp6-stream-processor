# tp6-stream-processor

## Objectif

Construire un processeur de stream avec fenêtres tumbling (60s), keyed state, watermark et gestion de la lateness.

---

## Prérequis

- Python 3.11+

---

## Installation

```bash
cd TPs/TP6_Stream_Processor
# Pas de dépendances externes
Exécution
bash
python src/main.py
Structure
text
TP6_Stream_Processor/
├── src/
│   ├── main.py           # Orchestration
│   ├── events.py         # Dataclass Event
│   ├── source.py         # EventSource (thread)
│   ├── processor.py      # StreamProcessor (fenêtres)
│   └── storage.py        # Stockage résultats
├── data/                 # Données d'entrée
├── logs/                 # Journaux
└── outputs/              # Résultats
Concepts clés
Concept	Valeur
Type de fenêtre	Tumbling (fixe, sans chevauchement)
Durée fenêtre	60 secondes
Clé de regroupement	(sensor_id, metric)
Watermark	Basé sur event_time
Lateness tolérée	120 secondes
Résultats
Indicateur	Valeur
Événements reçus	13
Fenêtres flushées	10
Late accepted	2
Dropped (lateness > 120s)	1
Fichiers générés :

outputs/window_results.json

outputs/state_checkpoint.json

logs/stream.log

Politique de lateness
Retard	Action
≤ 120s	Accepté (mise à jour de la fenêtre)
> 120s	Rejeté (log + compteur)
Sortie console
text
[SOURCE] Événement produit: evt-001 | event_time=2026-06-05T08:00:00 | sensor=A | temp=22.5
[PROCESSOR] Fenêtre flushée: window_start=2026-06-05T08:00:00 key=(A,temp) count=3 avg=23.1
[PROCESSOR] Late event accepted: evt-008 (retard=45s)
[PROCESSOR] Event dropped: evt-011 (retard=180s > 120s)
Difficultés rencontrées
Watermark : estimer le temps max des événements reçus pour fermer les fenêtres

Event time vs processing time : un événement peut arriver en retard

Keyed state : maintenir des agrégats par clé entre les fenêtres
