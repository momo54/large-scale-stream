# PySpark Structured Streaming WordCount

Ce petit projet montre comment exécuter un WordCount en Structured Streaming avec PySpark en lisant un flux texte depuis une socket TCP.

Fichiers:
- `wordcount_stream.py` : script PySpark qui lit depuis une socket TCP, découpe en mots et affiche les comptes sur la console.
- `tcp_server.py` : petit serveur TCP pour envoyer des lignes de test (entrez du texte dans la console pour l'envoyer).
- `requirements.txt` : dépendance `pyspark` pour exécuter localement (optionnel si vous utilisez une installation Spark existante).
 - `wikipedia_forwarder.py` : forwarder SSE pour la stream Wikimedia RecentChange; envoie les `user` vers une socket TCP.
 - `wikipedia_editors_stream.py` : script PySpark qui lit les noms d'éditeurs depuis la socket et compte les éditeurs les plus actifs.

Pré-requis
- Java 8+ installé
- Apache Spark 3.x (ou utiliser `pip install pyspark` pour un mode local)

Exécution (option A: avec spark-submit)
1. Démarrer le script Spark:

```bash
spark-submit --master local[*] wordcount_stream.py --host localhost --port 9999
```

2. Dans un autre terminal, lancer le serveur TCP de test et entrez des lignes:

```bash
python3 tcp_server.py --host localhost --port 9999
```

Les lignes que vous tapez dans `tcp_server.py` seront envoyées au job Spark et les comptes seront affichés en continu.

Option B: sans `spark-submit` (utilise l'API locale de `pyspark`)
1. Installer pyspark dans un environnement virtuel:

```bash
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt
```

2. Lancer le job:

```bash
python3 wordcount_stream.py --host localhost --port 9999
```

Notes
- Le `socket` source de Spark est destiné aux tests et ne garantit pas la tolérance aux pannes. Pour la production, utilisez Kafka ou un autre source persistante.
- Vous pouvez activer le découpage par fenêtre en utilisant `--window "10 seconds" --slide "5 seconds"`.

# Wikimedia recentchange use-case
1. Démarrer un serveur TCP qui acceptera les lignes (you can reuse `tcp_server.py`) :

```bash
python3 tcp_server.py --host localhost --port 9999
```

2. Lancer le forwarder SSE qui se connecte à Wikimedia et envoie les `user` vers le port :

```bash
python3 wikipedia_forwarder.py --mode server --host 0.0.0.0 --port 9999
```

3. Lancer le job PySpark qui compte les éditeurs :

```bash
python3 wikipedia_editors_stream.py --host localhost --port 999
```

Remarques
- Le forwarder utilise `requests` et se reconnecte automatiquement en cas de coupure.
- En production, préférez ingest via Kafka pour scalabilité et résilience.

Mode "server" (forwarder écoute et Spark se connecte)
--------------------------------------------------

Le forwarder peut aussi fonctionner en mode `server` : il écoute un port TCP local et transmet
les événements SSE (les `user`) à tous les clients qui se connectent. C'est pratique si vous
voulez exposer un endpoint local que Spark (ou plusieurs jobs Spark) peuvent consommer directement.

Exemple d'utilisation (mode server) :

1. Lancer le forwarder en mode server (écoute sur toutes les interfaces) :

```bash
python3 wikipedia_forwarder.py --mode server --host 0.0.0.0 --port 9999
```

2. Lancer le job Spark qui se connecte au forwarder :

```bash
python3 wikipedia_editors_stream.py --host localhost --port 999
```

Notes et conseils
- Si vous utilisez `--host 0.0.0.0`, le forwarder acceptera des connexions depuis les autres hôtes de votre réseau.
- Le mode `server` ne met pas en tampon sur disque : si aucun client n'est connecté, les événements SSE seront récupérés puis perdus.
- Pour arrêter proprement : envoyez Ctrl-C. Sur macOS/Linux le signal provoque typiquement un code de sortie 130 — c'est normal pour une interruption par l'utilisateur.
- Pour la production : remplacez ce pattern par un producteur Kafka/queue afin d'assurer durabilité et scalabilité.


Voir le stream Wikimedia dans un navigateur
-----------------------------------------

Vous pouvez visualiser le flux `recentchange` de Wikimedia de plusieurs façons :

- Ouvrir directement l'URL SSE dans un navigateur (affiche le flux brut) :

```bash
https://stream.wikimedia.org/v2/stream/recentchange
```

	Selon le navigateur, vous verrez un flux texte brut (événements préfixés par `data:`). Pour une meilleure expérience, utilisez l'une des options suivantes.

- Avec `curl` (affiche les événements en continu dans le terminal) :

```bash
curl -N https://stream.wikimedia.org/v2/Stream/recentchange
```

- Petit visualiseur HTML (ouvre dans le navigateur et loggue les événements dans la console) :

Créez un fichier `sse_viewer.html` contenant :

```html
<!doctype html>
<html>
	<head><meta charset="utf-8"><title>Wikimedia SSE viewer</title></head>
	<body>
		<h3>Wikimedia recentchange (EventStream)</h3>
		<pre id="out" style="white-space:pre-wrap;max-height:70vh;overflow:auto;border:1px solid #ccc;padding:8px"></pre>
		<script>
			const out = document.getElementById('out');
			const es = new EventSource('https://stream.wikimedia.org/v2/stream/recentchange');
			es.onmessage = (e) => {
				try {
					const j = JSON.parse(e.data);
					out.textContent = JSON.stringify(j, null, 2) + "\n\n" + out.textContent;
				} catch (err) {
					out.textContent = e.data + "\n\n" + out.textContent;
				}
			};
			es.onerror = (err) => console.error('SSE error', err);
		</script>
	</body>
</html>
```

Ouvrez ensuite ce fichier dans votre navigateur (double-cliquez ou `open sse_viewer.html`) — vous verrez les événements et pourrez interroger le JSON.

- Extensions / outils : il existe des extensions SSE / EventSource pour navigateurs (par ex. "SSE Viewer") qui affichent le flux de façon interactive.

Remarque : le flux est public mais si vous faites beaucoup de connexions anonymes, Wikimedia peut limiter ou demander un User-Agent descriptif. Utilisez un User-Agent lisible (email/contact) pour les scripts automatisés.

