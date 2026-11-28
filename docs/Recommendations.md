---
modified: 2026-11-28 15:21:21+00:00
---
# BacktestingOps – backtesting BTCUSDT / ETHUSDT na Radxa Cubie A5E

Dokument opisuje architekturę, decyzje technologiczne, sposób ingestu danych oraz codzienną pracę z systemem backtestingu. Skrypty będzie generować AI, a wyniki trafiają do raportów w plikach `.md`.

> **Status repozytorium:** obecna wersja zawiera wyłącznie początkowy szkielet instalacyjny. Moduły aplikacyjne i polecenia ingestu, świec, strategii oraz raportowania opisane niżej są planem docelowym, a nie gotową funkcjonalnością. Nie uruchamiaj ich, dopóki odpowiednie moduły i testy nie zostaną zaimplementowane.

---

## 1. Cel i założenia

- **Instrumenty:** BTCUSDT, ETHUSDT.
- **Dane:** transakcje (tiki) z Binance (`data.binance.vision`), pliki CSV w ZIP.
- **Strategie:**
  1. **Boty grid** – symulacja na wszystkich transakcjach (tick-by-tick).
  2. **Strategie sygnałowe** na świecach 15m / 1h / 4h / 1D (RSI i inne wskaźniki, także łączenie interwałów).
- **Środowisko:** Radxa Cubie A5E (sandbox Debian), 2 GB RAM, dołączony NAS 2 TB.
- **Autor kodu:** AI. Wynik: raport `.md`.

### Sprzęt i jego konsekwencje

| Parametr | Wartość | Konsekwencja |
|---|---|---|
| CPU | 8× Cortex-A55 (ARM64, aarch64) | Słabe rdzenie, in-order. Wolniejsze niż desktop kilkukrotnie na rdzeń. |
| RAM | **2 GB**, ok. 15% zajęte w idle (~300 MB) | Do dyspozycji realnie **ok. 1,6–1,7 GB**. To główne ograniczenie projektu. |
| Dysk | microSD / eMMC / NVMe M.2 2230 (PCIe 2.1 x1) | Dane robocze i katalogi tymczasowe tylko na NVMe (nie microSD). |
| Sieć | 2× Gigabit Ethernet | Do NAS maks. ok. 110 MB/s. |
| System | Debian (ARM64) | Wszystkie pakiety muszą mieć wersje aarch64. |

> Uwaga: specyfikacja wynika z dokumentacji Radxa Cubie A5E. Konkretną konfigurację sprawdź na maszynie: `lscpu`, `free -h`, `lsblk`.

---

## 2. Decyzje architektoniczne (podsumowanie)

| Decyzja | Wybór | Uzasadnienie |
|---|---|---|
| Silnik | **Python** (DuckDB + Polars + Numba) | Single-node, SQL i Python AI pisze bardzo dobrze, brak narzutu JVM. |
| Spark | **Nie** | Narzut operacyjny bez zysku na jednej maszynie, a przy 2 GB RAM JVM byłby nieopłacalny. |
| Format danych | **Parquet (zstd)** | Kolumnowy, kilkukrotnie mniejszy niż CSV, natywnie czytany przez DuckDB i Polars. |
| Delta Lake | **Nie** | Dane z Binance są append-only i niezmienne, więc ACID, time travel i MERGE są zbędne. |
| CSV | Tylko jako wejście tymczasowe | Po konwersji usuwamy CSV/ZIP. |
| Kontener (Docker) | **Nie** | Sandbox jest już izolacją, a przy 2 GB RAM kontener to dodatkowy narzut. Powtarzalność zapewnia `uv` + `bootstrap.sh` + Git. |
| Raport | Plik `.md` + wykresy PNG | Generowany skryptem z tabel wyników. |

### Rola narzędzi

| Warstwa | Narzędzie |
|---|---|
| ZIP/CSV → Parquet, agregacja tradów do świec 1m | **DuckDB** (duże dane, out-of-core) |
| Resampling 15m/1h/4h/1D, wskaźniki, łączenie interwałów | **Polars** (małe dane w pamięci) |
| Pętla gridu i strategie zależne od stanu | **Numba** |
| Zapis wyników, zapytania do raportu | **DuckDB** lub Polars |

**Dlaczego nie alternatywy:** PostgreSQL/TimescaleDB, ClickHouse i QuestDB wymagają osobnego serwera (na 2 GB RAM to zbyt kosztowne). pandas trzyma wszystko w RAM. Dask/Ray rozwiązują skalowanie na wiele maszyn, którego nie potrzebujemy.

**Dlaczego Polars obok DuckDB:** wskaźniki z wygładzaniem wykładniczym (RSI, EMA, ATR) są w Polars jednym wyrażeniem, a w SQL uciążliwe. `join_asof` ułatwia łączenie interwałów, a konwersja do NumPy dla Numba jest praktycznie bez kopiowania. Polars można pominąć, jeśli wolisz mniejszy stos, ale pandas byłby gorszym zamiennikiem.

---

## 3. Budżet pamięci (2 GB)

| Składnik | Budżet |
|---|---|
| System + usługi w idle | ~300 MB |
| DuckDB (`memory_limit`) | **700–800 MB** |
| Zapas na bufory OS, Python, narzut | ~300–400 MB |
| Swap / zram | zabezpieczenie przed OOM, nie plan podstawowy |

Zasady:

1. **Jeden ciężki proces naraz** (ingest *albo* sweep gridu).
2. **Nigdy nie ładuj całego archiwum tików do RAM.** Pracuj partiami: miesiąc przy ingeście, dzień lub tydzień przy gridzie.
3. W Polars używaj `scan_parquet` (lazy) i `collect(streaming=True)` przy większych operacjach.
4. Tablice dla Numba przygotowuj z jednej partii. Przykład: jeden dzień BTCUSDT to rząd milionów wierszy, czyli kilkadziesiąt MB na kolumnę `float64`. Zmierz to na swoich danych.
5. Przy `multiprocessing` używaj **2–3 workerów**, każdy z własną partią danych (przekazuj ścieżki do plików, nie same dane).

---

## 4. Konfiguracja systemu (jednorazowo)

### 4.1 Pamięć i swap

```bash
free -h
zramctl                 # sprawdź, czy zram już jest włączony
swapon --show
```

- Jeśli nie ma zram, włącz go (np. `zram-tools`) o rozmiarze ok. 50% RAM.
- Opcjonalnie niewielki swapfile na NVMe (1–2 GB) jako ostatnia linia obrony. Swap na NVMe zużywa nośnik, więc to zabezpieczenie, nie plan działania.
- `vm.swappiness` ustaw umiarkowanie, np. 20–40, i sprawdź zachowanie pod obciążeniem.

### 4.2 Dyski i uprawnienia

```
NVMe (lokalny, szybki):
  /data/work/        # katalog tymczasowy, rozpakowane CSV, DuckDB temp_directory
  /data/hot/         # Parquet świec, wyniki, bieżące dane robocze
  /srv/strategy-backtesting/           # repozytorium Git z kodem

NAS (2 TB, archiwum):
  /nas/binance/raw/      # ZIP z Binance (opcjonalnie, read-only dla skryptów backtestu)
  /nas/binance/trades/   # Parquet tradów (archiwum)
```

- Katalogi z archiwum (`/nas/.../raw`, `/nas/.../trades`) montuj w trybie **read-only** dla procesów backtestu. Zapis tylko przez skrypt ingestu.
- Błąd w wygenerowanym skrypcie nie powinien móc skasować archiwum zbieranego godzinami.
- **Plików bazy `.duckdb` nie trzymaj na NAS** (blokady plików na NFS/SMB bywają zawodne). Parquet na NAS jest bezpieczny.
- `temp_directory` DuckDB ustaw na lokalny NVMe.

### 4.3 Chłodzenie

Obliczenia na 8 rdzeniach A55 bez radiatora lub wentylatora kończą się throttlingiem. Monitoruj temperaturę podczas długich runów (`cat /sys/class/thermal/thermal_zone*/temp`).

---

## 5. Instalacja środowiska (`uv`, bez kontenera)

### 5.1 Struktura repozytorium

```
/srv/strategy-backtesting/
├── pyproject.toml
├── uv.lock
├── bootstrap.sh
├── configs/
│   ├── ingest.yaml
│   ├── grid_btc_example.yaml
│   └── rsi_eth_example.yaml
├── bt/
│   ├── __init__.py
│   ├── ingest.py          # ZIP/CSV → Parquet, walidacja
│   ├── candles.py         # trady → świece 1m → 15m/1h/4h/1D
│   ├── indicators.py      # RSI, EMA, ATR (Polars)
│   ├── engine.py          # wspólne: fee, metryki, zapis wyników
│   ├── strategies/
│   │   ├── grid.py        # pętla Numba
│   │   └── rsi.py         # strategie sygnałowe
│   └── report.py          # Parquet wyników → raport .md + PNG
├── tests/
└── docs/BacktestingOps.md
```

### 5.2 `pyproject.toml` (bieżący szkielet)

Poniższy fragment odpowiada konfiguracji tego repozytorium: nazwa dystrybucji to `strategy-backtesting`, a `pytest` należy do grupy deweloperskiej, nie do zależności runtime.

```toml
[project]
name = "strategy-backtesting"
version = "0.1.0"
description = "Resource-conscious crypto strategy backtesting scaffold"
readme = "README.md"
requires-python = ">=3.12"
dependencies = [
  "duckdb>=1.2",
  "matplotlib>=3.9",
  "numba>=0.61",
  "numpy>=2.1",
  "polars>=1.20",
  "pyarrow>=19",
  "pyyaml>=6.0",
  "requests>=2.32",
]

[dependency-groups]
dev = ["pytest>=8.3"]

[build-system]
requires = ["hatchling>=1.26"]
build-backend = "hatchling.build"

[tool.hatch.build.targets.wheel]
packages = ["bt"]
```

### 5.3 `bootstrap.sh` (szkielet bez uprawnień root)

Pakiety systemowe i katalogi danych przygotowuje się osobno przez administratora. Nie uruchamiaj z tego skryptu instalatora `uv` przez potok do powłoki ani rekurencyjnego `chown` na `/data`; repozytorium używa istniejącego, nieuprzywilejowanego konta `backtest`.

```bash
#!/usr/bin/env bash
set -euo pipefail

if [[ "$EUID" -eq 0 ]]; then
  printf 'Uruchom bootstrap jako nieuprzywilejowany użytkownik projektu, nie root.\n' >&2
  exit 1
fi

for path in /data/work /data/hot; do
  if [[ ! -d "$path" || ! -w "$path" ]]; then
    printf 'Brak katalogu z prawem zapisu: %s\n' "$path" >&2
    exit 1
  fi
done

cd /srv/strategy-backtesting
uv sync --locked
uv run pytest
uv run python -c 'import duckdb, polars, numba, pyarrow; from bt.diagnostics import numba_smoke; print("wersje:", duckdb.__version__, polars.__version__, numba.__version__, pyarrow.__version__); assert numba_smoke() == 45.0'
```

### 5.4 Pierwszy test na ARM64

Zanim zbudujesz cokolwiek więcej, sprawdź, czy pakiety instalują się na aarch64 i czy Numba kompiluje funkcję:

```bash
uv run python - <<'EOF'
import numba, numpy as np
@numba.njit(cache=True)
def f(a):
    s = 0.0
    for x in a: s += x
    return s
print(f(np.arange(10, dtype=np.float64)))
EOF
```

Jeśli któryś pakiet nie ma gotowej wersji dla aarch64, zgłoś to od razu, bo wpływa na wybór stosu.

---

## 6. Ingest danych

### 6.1 Źródło i wybór danych

Źródło: `https://data.binance.vision`. Dla każdego symbolu dostępne są pliki miesięczne (`monthly`) i dzienne (`daily`), każdy w ZIP z plikiem CSV i osobnym plikiem `.CHECKSUM`.

| Wariant | Ścieżka (wzór) |
|---|---|
| Spot, aggTrades | `data/spot/monthly/aggTrades/BTCUSDT/BTCUSDT-aggTrades-YYYY-MM.zip` |
| Futures USD-M, aggTrades | `data/futures/um/monthly/aggTrades/BTCUSDT/BTCUSDT-aggTrades-YYYY-MM.zip` |

**Zweryfikuj dokładne ścieżki i układ kolumn na stronie Binance, zanim uruchomisz masowe pobieranie.**

- **aggTrades vs trades:** do gridu zwykle wystarczy `aggTrades` (tradów zagregowanych po cenie, stronie i czasie). Pełne `trades` bierz tylko, jeśli potrzebujesz maksymalnej wierności. Zajmują wielokrotnie więcej miejsca.
- **Spot czy futures** (decyzja do podjęcia, patrz sekcja 13): wpływa na źródło danych, strukturę opłat i model gridu (futures: dźwignia, funding, likwidacja).
- Najnowszy, niepełny miesiąc pobierz z plików `daily`.

### 6.2 Znane pułapki w danych

1. **Układ kolumn różni się** między spot a futures. Spot ma zwykle 8 kolumn (`agg_trade_id, price, qty, first_trade_id, last_trade_id, timestamp, is_buyer_maker, is_best_match`), futures zwykle 7 (bez `is_best_match`, z `transact_time` zamiast `timestamp`).
2. **Nagłówek:** część plików ma nagłówek, a część nie. Czytaj kolumny jako tekst i filtruj wiersze nienumeryczne.
3. **Jednostka czasu:** timestamp w danych spot może być w milisekundach albo mikrosekundach, zależnie od okresu. Normalizuj do **milisekund** przy ingeście (wartości >= 1e14 dziel przez 1000) i sprawdź to na próbce.
4. **Luki:** sprawdzaj ciągłość `agg_trade_id` w obrębie pliku i na granicach miesięcy.
5. **Duplikaty** na granicach plików dziennych i miesięcznych.
6. **DuckDB nie czyta ZIP natywnie.** Rozpakuj plik do katalogu tymczasowego (`unzip`), wczytaj CSV, a następnie usuń rozpakowany plik.

### 6.3 Docelowy format Parquet (trady)

Schemat po ingeście:

| Kolumna | Typ | Opis |
|---|---|---|
| `agg_trade_id` | BIGINT | Do kontroli ciągłości i porządkowania |
| `ts_ms` | BIGINT | Czas w milisekundach (znormalizowany) |
| `price` | DOUBLE | Cena |
| `qty` | DOUBLE | Ilość bazowa |
| `is_buyer_maker` | BOOLEAN | `true` = sprzedający był takerem |

Układ plików (jeden plik na miesiąc, trwale i niezmiennie):

```
/nas/binance/trades/market=spot/symbol=BTCUSDT/year=2024/month=03/part.parquet
```

Pozostałe kolumny (`first_trade_id`, `last_trade_id`, `is_best_match`) pomijamy, bo nie są potrzebne do backtestów.

### 6.4 Ustawienia DuckDB przy 2 GB RAM

```sql
SET memory_limit = '800MB';
SET threads = 2;
SET temp_directory = '/data/work/duckdb_tmp';
SET preserve_insertion_order = false;   -- mniejsze zużycie pamięci przy zapisie
```

### 6.5 Pipeline ingestu (jeden miesiąc na raz)

Dla każdego `(market, symbol, rok, miesiąc)`:

1. **Pobierz** ZIP i `.CHECKSUM` do `/data/work/`.
2. **Zweryfikuj** sumę kontrolną (SHA256).
3. **Rozpakuj** CSV do `/data/work/`.
4. **Skonwertuj** do Parquet jednym zapytaniem DuckDB.
5. **Zwaliduj** wynik (liczba wierszy, ciągłość ID, zakres czasu, brak ts poza miesiącem).
6. **Zapisz** wpis do manifestu (status, liczba wierszy, min/max ts, czas trwania).
7. **Usuń** CSV z `/data/work/`. ZIP usuń lub przenieś na NAS jako kopię, jeśli chcesz zachować.

Skrypt musi być **wznawialny**: pomija miesiące oznaczone w manifeście jako `ok`, a przerwany miesiąc przetwarza od zera.

Przykład konwersji (spot, 8 kolumn; dla futures zmień listę kolumn na 7):

```sql
COPY (
  SELECT
    TRY_CAST(agg_trade_id AS BIGINT)                       AS agg_trade_id,
    CASE WHEN TRY_CAST(ts AS BIGINT) >= 100000000000000
         THEN TRY_CAST(ts AS BIGINT) // 1000
         ELSE TRY_CAST(ts AS BIGINT) END                   AS ts_ms,
    TRY_CAST(price AS DOUBLE)                              AS price,
    TRY_CAST(qty AS DOUBLE)                                AS qty,
    lower(is_buyer_maker) = 'true'                         AS is_buyer_maker
  FROM read_csv(
    '/data/work/BTCUSDT-aggTrades-2024-03.csv',
    header = false,
    columns = {
      'agg_trade_id':'VARCHAR','price':'VARCHAR','qty':'VARCHAR',
      'first_trade_id':'VARCHAR','last_trade_id':'VARCHAR',
      'ts':'VARCHAR','is_buyer_maker':'VARCHAR','is_best_match':'VARCHAR'
    }
  )
  WHERE TRY_CAST(agg_trade_id AS BIGINT) IS NOT NULL   -- odfiltrowuje wiersz nagłówka
  ORDER BY agg_trade_id
) TO '/nas/binance/trades/market=spot/symbol=BTCUSDT/year=2024/month=03/part.parquet'
  (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 500000);
```

> Jeśli `ORDER BY` przy dużym miesiącu przekracza limit pamięci, DuckDB zrzuci dane na dysk (`temp_directory`). Zmierz to na jednym miesiącu. Dane Binance są i tak zwykle posortowane po `agg_trade_id`, więc w razie problemów można pominąć sortowanie i zweryfikować kolejność walidacją.

### 6.6 Walidacja po konwersji

```sql
SELECT
  count(*)                                         AS n,
  min(ts_ms), max(ts_ms),
  min(agg_trade_id), max(agg_trade_id),
  max(agg_trade_id) - min(agg_trade_id) + 1 - count(*) AS brakujace_id,
  count(*) FILTER (WHERE price <= 0 OR qty <= 0)   AS bledne_wartosci
FROM read_parquet('.../part.parquet');
```

Oczekiwane: `brakujace_id = 0` (lub znany, udokumentowany wyjątek), `bledne_wartosci = 0`, zakres czasu mieści się w miesiącu. Dodatkowo sprawdź ciągłość ID na granicy z poprzednim miesiącem.

### 6.7 Czas i pierwszy test

Nie szacuj czasu całego archiwum na podstawie założeń. Zmierz go:

1. Skonwertuj **jeden miesiąc** BTCUSDT.
2. Zanotuj czas, szczytowe zużycie RAM (`/usr/bin/time -v`) i rozmiar Parquet.
3. Przemnóż przez liczbę miesięcy.

Konwersja jest jednorazowa, więc nawet wolna jest akceptowalna. Uruchamiaj ją w tle (`tmux`/`nohup`) z logiem.

### 6.8 Gospodarka dyskiem

- Po konwersji kasuj CSV. ZIP-y trzymaj tylko, jeśli chcesz mieć możliwość odtworzenia danych bez ponownego pobierania (NAS ma miejsce).
- Dla spot nie ma potrzeby pobierania wszystkich lat, jeśli strategie dotyczą ostatnich lat. Zacznij od ostatnich 12–24 miesięcy, a resztę dołóż, gdy pipeline działa.

---

## 7. Świece i wskaźniki

### 7.1 Zasada

**Świece buduj z tradów raz.** Nie licz ich w każdym backteście. Wskaźniki liczy się na świecach i zapisuje obok.

```
/data/hot/candles/symbol=BTCUSDT/tf=1m.parquet
/data/hot/candles/symbol=BTCUSDT/tf=15m.parquet
/data/hot/candles/symbol=BTCUSDT/tf=1h.parquet
/data/hot/candles/symbol=BTCUSDT/tf=4h.parquet
/data/hot/candles/symbol=BTCUSDT/tf=1d.parquet
```

Świece 1m z kilku lat to kilka milionów wierszy, czyli małe dane mieszczące się w pamięci.

### 7.2 Świece 1m z tradów (DuckDB, miesiąc po miesiącu)

```sql
COPY (
  SELECT
    (ts_ms // 60000) * 60000                              AS open_time_ms,
    arg_min(price, agg_trade_id)                          AS open,
    max(price)                                            AS high,
    min(price)                                            AS low,
    arg_max(price, agg_trade_id)                          AS close,
    sum(qty)                                              AS volume,
    sum(qty) FILTER (WHERE NOT is_buyer_maker)            AS taker_buy_volume,
    count(*)                                              AS n_trades
  FROM read_parquet('/nas/binance/trades/market=spot/symbol=BTCUSDT/year=2024/month=03/*.parquet')
  GROUP BY 1
  ORDER BY 1
) TO '/data/hot/candles_parts/BTCUSDT_1m_2024-03.parquet' (FORMAT PARQUET, COMPRESSION ZSTD);
```

Następnie złącz miesięczne części w jeden plik świec 1m.

Kontrole jakości: brak luk w minutach (lub udokumentowane przerwy), `high >= max(open, close)`, `low <= min(open, close)`. Opcjonalnie porównaj wybrane dni ze świecami `klines` z Binance.

### 7.3 Wyższe interwały (Polars)

- Resampling 1m → 15m / 1h / 4h / 1D przez `group_by_dynamic` (wyrównanie do UTC).
- Zapisuj `open_time` i `close_time`. `close_time` jest kluczowy przy łączeniu interwałów.

### 7.4 Wskaźniki (Polars)

Przykład RSI Wildera (okres 14):

```python
import polars as pl

def rsi(df: pl.DataFrame, n: int = 14, col: str = "close") -> pl.DataFrame:
    d = pl.col(col).diff()
    gain = pl.when(d > 0).then(d).otherwise(0.0)
    loss = pl.when(d < 0).then(-d).otherwise(0.0)
    avg_gain = gain.ewm_mean(alpha=1 / n, adjust=False, min_samples=n)
    avg_loss = loss.ewm_mean(alpha=1 / n, adjust=False, min_samples=n)
    return df.with_columns((100 - 100 / (1 + avg_gain / avg_loss)).alias(f"rsi_{n}"))
```

> Nazwa parametru `min_samples` zależy od wersji Polars (starsze używają `min_periods`). Sprawdź w zainstalowanej wersji. Zweryfikuj też wynik z referencyjną implementacją na małej próbce.

---

## 8. Strategie

### 8.1 Strategie sygnałowe (15m / 1h / 4h / 1D)

- Wektoryzacja w Polars/NumPy. Przy logice zależnej od stanu (stop, trailing, pozycja) użyj Numba.
- **Zakaz look-ahead:** sygnał liczony na **zamkniętej** świecy, wykonanie na **otwarciu następnej** (`shift(1)`).
- **Łączenie interwałów** (np. trend z 4h, wejście z 15m): `join_asof` po czasie **zamknięcia** świecy wyższego interwału (`strategy="backward"`). Świeca 4h jest dostępna dopiero po jej zamknięciu, a nie od jej otwarcia.
- Fee (maker/taker) i poślizg uwzględniaj zawsze, także w prostych testach.

### 8.2 Grid boty (tick-by-tick)

Symulacja gridu jest **sekwencyjna i zależna od ścieżki** (otwarte zlecenia, pozycja i saldo zależą od poprzedniego ticka), więc nie da się jej podzielić na partycje po czasie. Równolegle uruchamia się **różne zestawy parametrów**.

Implementacja:

- Pętla zdarzeń w **Numba** (`@njit(cache=True)`) po tablicach NumPy: `ts_ms`, `price`, `qty`.
- Dane wczytuj partiami (dzień/tydzień) i przekazuj stan (pozycja, saldo, otwarte poziomy) między partiami.
- Zlecenie limit uznaj za wypełnione, gdy cena transakcji go **przekroczy**, a nie tylko dotknie (ostrożniejsze założenie).
- Uwzględnij: fee maker/taker, minimalny notional, krok ceny i ilości (tick size / step size), poślizg.
- Dla **futures** dodatkowo: dźwignia, margin, funding, cena likwidacji.
- Co zapisywać: krzywa equity (próbkowana np. co minutę, nie co tik), liczba wypełnień, zapłacone fee, maksymalna pozycja, czas w pozycji.

### 8.3 Podejście dwustopniowe (konieczność przy tym sprzęcie)

1. **Screening szeroki** na świecach 1m: tysiące kombinacji parametrów (zakres, liczba poziomów, krok, fee). Przybliżone założenia, np. konserwatywne przy świecy, która dotyka kilku poziomów.
2. **Walidacja wąska** na pełnych tikach: tylko kilku–kilkunastu najlepszych kandydatów.
3. Ewentualnie ogranicz tiki do wybranych okresów (np. ostatnie 6–12 miesięcy).

### 8.4 Równoległość

- `multiprocessing` z 2–3 workerami (patrz budżet pamięci).
- Każdy worker dostaje listę parametrów i ścieżki do danych, a wyniki zwraca jako małe tabele.
- Nie przesyłaj tablic tików między procesami. Każdy worker czyta swoją partię z Parquet (lub z `np.load(mmap_mode="r")`, jeśli dzienne tablice są zapisane jako `.npy`).

---

## 9. Organizacja pracy z AI

### 9.1 Zasady

1. **Jeden moduł, jedna odpowiedzialność** (patrz struktura w sekcji 5.1).
2. **Konfiguracja w YAML.** AI zmienia konfigurację i dopisuje strategie, nie przepisuje silnika.
3. **Testy na małej próbce ze znanym wynikiem:** 1 dzień danych i ręcznie policzony grid. To najlepsza ochrona przed cichymi błędami generowanymi przez AI.
4. **Każdy run** dostaje `run_id`, hash parametrów i hash commita Git.
5. **Raport powstaje wyłącznie z tabel wyników**, nie z ponownego liczenia.
6. **Przed uruchomieniem długiego runu**: szybki test na krótkim zakresie (np. 1 tydzień) i sprawdzenie zużycia RAM.

### 9.2 Przykład konfiguracji gridu (`configs/grid_btc_example.yaml`)

```yaml
run:
  name: grid_btc_baseline
  market: spot            # spot | futures_um
  symbol: BTCUSDT
  period: { start: "2024-01-01", end: "2024-12-31" }
  data_mode: ticks        # candles_1m | ticks

account:
  initial_quote: 10000
  fee_maker: 0.001        # ustaw wg własnej taryfy
  fee_taker: 0.001
  slippage_bps: 0

exchange_rules:
  tick_size: 0.01
  step_size: 0.00001
  min_notional: 5

strategy:
  type: grid
  params:
    lower: 40000
    upper: 70000
    levels: 40
    order_size_quote: 200
```

### 9.3 Przykład konfiguracji sygnałowej (`configs/rsi_eth_example.yaml`)

```yaml
run:
  name: rsi_eth_15m_with_4h_trend
  market: spot
  symbol: ETHUSDT
  period: { start: "2023-01-01", end: "2024-12-31" }
  data_mode: candles

strategy:
  type: rsi
  entry_tf: 15m
  trend_tf: 4h
  params:
    rsi_period: 14
    rsi_buy_below: 30
    rsi_sell_above: 70
    trend_filter: ema_200
```

### 9.4 Wskazówki do promptów dla AI

- Podawaj **ścieżki, schematy Parquet i limity pamięci** (2 GB, `memory_limit` 800 MB).
- Wymagaj: brak look-ahead, partie zamiast ładowania całości, `cache=True` w Numba, testy jednostkowe.
- Każda zmiana silnika wymaga uruchomienia testów (`uv run pytest`) przed zaakceptowaniem.
- Zlecaj małe zmiany (jeden moduł), a nie przepisywanie całego projektu.

---

## 10. Wyniki i raportowanie

### 10.1 Przechowywanie wyników

```
/data/hot/results/runs.parquet          # 1 wiersz = 1 run (run_id, parametry, metryki, hash commita)
/data/hot/results/equity/run_id=.../    # krzywe equity (próbkowane)
/data/hot/results/trades/run_id=.../    # opcjonalnie lista transakcji strategii
```

### 10.2 Metryki

Zwrot całkowity i CAGR, maksymalny drawdown, Sharpe i Sortino, profit factor, liczba transakcji, ekspozycja (czas w pozycji), zapłacone fee, ocena wrażliwości na parametry.

### 10.3 Szablon raportu `.md` (`/reports/raport_<run_id>.md`)

```markdown
# Raport backtestu: <nazwa> (run_id: <id>)

## Podsumowanie
Jedno–dwa zdania z wnioskiem (zwrot, drawdown, główne ryzyko).

## Konfiguracja
- Rynek / symbol / okres / tryb danych
- Fee, poślizg, reguły giełdy
- Parametry strategii
- Wersja kodu: <hash commita>, hash parametrów: <hash>

## Wyniki
| Metryka | Wartość |
|---|---|
| Zwrot / CAGR | ... |
| Max drawdown | ... |
| Sharpe / Sortino | ... |
| Profit factor | ... |
| Liczba transakcji | ... |
| Ekspozycja | ... |
| Zapłacone fee | ... |

## Wykresy
![Equity](img/<run_id>_equity.png)
![Drawdown](img/<run_id>_drawdown.png)
![Heatmapa parametrów](img/<run_id>_heatmap.png)

## Najlepsze / najgorsze zestawy parametrów
Tabela top 10 i bottom 5.

## Ograniczenia i założenia
- Model wypełnień, poślizg, brak wpływu na rynek
- Okres in-sample / out-of-sample
- Uwagi o jakości danych (luki, wyjątki)
```

### 10.4 Walidacja out-of-sample

- Dziel okres na część do doboru parametrów (in-sample) i część do weryfikacji (out-of-sample), a najlepiej stosuj walk-forward.
- Wysokie wyniki z szerokiego sweepu parametrów to nadal tylko hipoteza (ryzyko overfittingu). Raport powinien zawsze pokazywać wyniki poza próbą.

---

## 11. Docelowy workflow aplikacyjny (jeszcze niezaimplementowany)

> **Plan, nie instrukcja do uruchomienia:** polecenia `bt.ingest`, `bt.candles`, `bt.engine`, `bt.report` i powiązane testy poniżej są przykładowym celem. Te moduły nie istnieją w bieżącym szkielecie; nie uruchamiaj ich, dopóki kod i testy nie zostaną dodane.

### 11.1 Jednorazowo (setup)

```bash
cd /srv/strategy-backtesting && ./bootstrap.sh
uv run pytest                                   # testy dymne
uv run python -m bt.ingest --config configs/ingest.yaml --month 2024-03   # test na 1 miesiącu
```

Zmierz czas, RAM i rozmiar, a potem uruchom resztę zakresu w tle:

```bash
tmux new -s ingest
uv run python -m bt.ingest --config configs/ingest.yaml 2>&1 | tee -a /data/work/ingest.log
```

### 11.2 Po ingeście

```bash
uv run python -m bt.candles --symbol BTCUSDT --symbol ETHUSDT      # świece 1m → 15m/1h/4h/1D + wskaźniki
uv run pytest tests/test_candles.py                                 # kontrola jakości
```

### 11.3 Cykl eksperymentu

1. AI tworzy lub zmienia konfigurację YAML (i ewentualnie moduł strategii).
2. Test na krótkim zakresie: `uv run python -m bt.engine --config configs/X.yaml --period 2024-03-01:2024-03-07`.
3. Pełny run (screening na świecach 1m).
4. Walidacja najlepszych kandydatów na tikach.
5. `uv run python -m bt.report --run-id <id>` generuje raport `.md`.
6. Commit do Git (konfiguracja + kod + raport) i opcjonalnie kopia raportów na NAS.

### 11.4 Podział pracy między maszyny

| Zadanie | Gdzie |
|---|---|
| Pobieranie i konwersja do Parquet | Cubie A5E (wolne, ale jednorazowe) |
| Świece, wskaźniki, strategie sygnałowe | Cubie A5E |
| Screening gridu na świecach 1m | Cubie A5E (małe sweepy) |
| Duże sweepy gridu na tikach | Mocniejsza maszyna lub wynajęta VM na kilka godzin |

Ponieważ dane są w Parquet, a kod i konfiguracja są w Git, przeniesienie obliczeń na mocniejszą maszynę wymaga tylko `bootstrap.sh`, skopiowania danych i uruchomienia tych samych komend.

### 11.5 Monitoring podczas długich runów

```bash
htop                       # RAM, CPU
free -h                    # pamięć i swap
cat /sys/class/thermal/thermal_zone*/temp
df -h /data /nas
```

Jeśli proces zostaje zabity przez OOM (`dmesg | grep -i oom`), zmniejsz `memory_limit`, liczbę wątków lub rozmiar partii.

---

## 12. Typowe pułapki (lista kontrolna)

- [ ] Look-ahead: sygnał ze świecy zamkniętej, wykonanie na następnej. `join_asof` po `close_time`.
- [ ] Timestampy: ms vs µs (spot), strefa UTC.
- [ ] Luki w `agg_trade_id` i w świecach.
- [ ] Fee: maker vs taker, zgodne z faktyczną taryfą konta.
- [ ] Reguły giełdy: tick size, step size, min notional.
- [ ] Grid: wypełnienie dopiero po przekroczeniu ceny, nie dotknięciu.
- [ ] Futures: funding, dźwignia, likwidacja.
- [ ] Pamięć: żadnego ładowania całego archiwum, partie, `memory_limit`.
- [ ] Pliki `.duckdb` poza NAS, `temp_directory` na NVMe.
- [ ] Archiwum tików montowane read-only dla procesów backtestu.
- [ ] Overfitting: wyniki out-of-sample i walk-forward.
- [ ] Throttling termiczny podczas długich obliczeń.

---

## 13. Otwarte decyzje

| Pytanie                                                                | Wpływ                                                               | Odp                             |
| ---------------------------------------------------------------------- | ------------------------------------------------------------------- | ------------------------------- |
| **Spot czy futures?**                                                  | Źródło danych, opłaty, model gridu (dźwignia, funding, likwidacja). | futures                         |
| Jaki zakres czasowy danych (ile lat wstecz)?                           | Rozmiar archiwum i czas ingestu.                                    | od 2016                         |
| Konkretny wariant płytki (A527 czy T527, 2 GB RAM) i typ dysku (NVMe?) | Wydajność I/O i temp.                                               | A527, bez NVMs (karta CD + SMB) |
| Taryfa fee konta (poziom VIP, BNB discount)                            | Realizm wyników.                                                    | VIP: 0, discount: disable       |
| Czy płytka obsługuje inne usługi?                                      | Konkurencja o RAM/I/O, wymaga okien czasowych lub limitów.          | Nie / pomijalne                 |
|                                                                        |                                                                     |                                 |

---

## 14. Kolejność wdrożenia (plan)

1. Sprawdzenie sprzętu (`lscpu`, `free -h`, `lsblk`), konfiguracja zram/swap, montowanie NAS (read-only dla archiwum).
2. `bootstrap.sh`, test instalacji pakietów i kompilacji Numba na ARM64.
3. Ingest jednego miesiąca, pomiar czasu, RAM i rozmiaru, walidacja.
4. Ingest pozostałego zakresu w tle.
5. Świece 1m, wyższe interwały, wskaźniki, testy jakości.
6. Strategia sygnałowa jako pierwszy pełny przepływ (konfiguracja → run → raport).
7. Grid: test na jednym dniu z ręcznie policzonym wynikiem, screening na 1m, walidacja na tikach.
8. Automatyzacja raportów i archiwizacja wyników.
