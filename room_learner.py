import time

MIN_MARGIN = 1.2  # solo risposte nette (la soglia "non so" del Pi è 0,93): una foto con etichetta dubbia peggiora l'indice
STABLE_S = 30.0  # la stessa stanza, sempre netta, per tanto prima di fidarsi
SAVE_EVERY_S = 120.0  # intervallo minimo tra due foto della stessa stanza
ARRIVAL_EVERY_S = 20.0  # dopo un arrivo (verità certa) si può salvare più spesso
MAX_PER_DAY = 20  # tetto di foto automatiche al giorno per stanza


class RoomLearner:
    """Decide quando una foto scattata dal robot si può salvare con l'etichetta della stanza.

    Non si fida della sola previsione (le foto sbagliate si rinforzerebbero da sole): salva quando
      - il Pi ha appena annunciato di essere arrivato nella stanza dell'obiettivo ("arrivato", verità certa), oppure
      - la previsione è la stessa e netta (margine >= MIN_MARGIN) da STABLE_S secondi di fila.
    Ogni stanza ha un intervallo minimo e un tetto giornaliero, così l'indice non si riempie di scatti quasi uguali.
    Non scatta né salva niente da solo: observe()/arrived() ritornano l'etichetta da salvare o None.
    """

    def __init__(self, known_rooms, clock=time.time):
        self.known_rooms = known_rooms  # callable: nomi delle stanze che hanno già una cartella di foto
        self.clock = clock
        self._run = None  # (stanza, da quando è netta)
        self._last = {}  # stanza -> istante dell'ultima foto
        self._today = None
        self._count = {}

    def _allowed(self, room, every, now):
        day = time.strftime("%Y%m%d", time.localtime(now))
        if day != self._today:
            self._today, self._count = day, {}
        return (room in self.known_rooms() and self._count.get(room, 0) < MAX_PER_DAY
                and now - self._last.get(room, -1e9) >= every)

    def _taken(self, room, now):
        self._last[room] = now
        self._count[room] = self._count.get(room, 0) + 1
        return room

    def observe(self, perception):
        """Un messaggio robot/perception. Ritorna la stanza da fotografare o None."""
        now = self.clock()
        room, margin = perception.get("room"), perception.get("margin")
        if not room or margin is None or margin < MIN_MARGIN:
            self._run = None
            return None
        if self._run is None or self._run[0] != room:
            self._run = (room, now)
            return None
        if now - self._run[1] >= STABLE_S and self._allowed(room, SAVE_EVERY_S, now):
            return self._taken(room, now)
        return None

    def arrived(self, room):
        """Il Pi ha detto "arrivato" in room. Ritorna room da fotografare o None."""
        now = self.clock()
        if self._allowed(room, ARRIVAL_EVERY_S, now):
            return self._taken(room, now)
        return None
