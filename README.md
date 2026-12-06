# Proxy Auto-Updater (123 Fonti + GitHub Actions)

Aggiorna in automatico liste di proxy **SOCKS5**, **SOCKS4** e **HTTP** scaricate da **123 fonti**, filtrate per latenza e verificate anche su porta **IMAP SSL (993)**.

## File generati automaticamente
- `all_valid.txt`: tutte le proxy vive nel formato pulito `ip:port` (senza prefissi `http://` o `socks://`), ordinate dalla più veloce.
- `imap_valid.txt`: solo le proxy vive che aprono IMAP SSL (`993`, `* OK`) nel formato pulito `ip:port`, ordinate dalla più veloce.
- `socks5.txt`, `socks4.txt`, `http.txt`: proxy divise per protocollo nel formato `ip:port`.
- `stats.json`: statistiche dell'ultimo aggiornamento (`updated_utc`, fonti OK, conteggi, durata).
- `sources_report.txt`: elenco completo di tutte le 123 fonti con stato `[OK]`/`[FAIL]`, regole del check e conteggio degli scarti.

---

## Come attivarlo su GitHub

1. **Crea un repository pubblico su GitHub** (es. `my-proxies`): sui repository pubblici i minuti di GitHub Actions sono gratuiti.
2. **Carica questi file** nel repository mantenendo esattamente la struttura delle cartelle:
   - `requirements.txt`
   - `update_proxies.py`
   - `README.md`
   - `.github/workflows/update-proxies.yml`
3. **Abilita i permessi di scrittura per Actions**:
   - Nel repository vai su **Settings** → **Actions** → **General**.
   - In **Workflow permissions** seleziona **Read and write permissions** e clicca **Save**.
4. **Avvia il primo aggiornamento manuale**:
   - Vai nella scheda **Actions** → **Auto Update Proxies** → **Run workflow**.
5. **Usa i tuoi link fissi `raw.githubusercontent.com`** (sostituendo `TUO_UTENTE` e `TUO_REPO`):
   - Tutte le proxy vive: `https://raw.githubusercontent.com/TUO_UTENTE/TUO_REPO/main/all_valid.txt`
   - Solo IMAP 993 OK: `https://raw.githubusercontent.com/TUO_UTENTE/TUO_REPO/main/imap_valid.txt`
   - Solo SOCKS5: `https://raw.githubusercontent.com/TUO_UTENTE/TUO_REPO/main/socks5.txt`
   - Solo SOCKS4: `https://raw.githubusercontent.com/TUO_UTENTE/TUO_REPO/main/socks4.txt`
   - Solo HTTP: `https://raw.githubusercontent.com/TUO_UTENTE/TUO_REPO/main/http.txt`
   - Statistiche JSON: `https://raw.githubusercontent.com/TUO_UTENTE/TUO_REPO/main/stats.json`

## Nota su frequenza e cache
- Il workflow è impostato su `*/15 * * * *` (ogni ~15 minuti, compatibile con la coda cron di GitHub Actions). Puoi cambiarlo in `*/5 * * * *` nel file `.github/workflows/update-proxies.yml`, tenendo conto che GitHub può ritardare i cron di qualche minuto e `raw.githubusercontent.com` può tenere in cache i file fino a ~5 minuti.
- È possibile regolare i limiti via variabili d'ambiente: `MAX_TEST_SOCKS5`, `MAX_TEST_SOCKS4`, `MAX_TEST_HTTP`, `TEST_TIMEOUT`, `IMAP_TIMEOUT`.
