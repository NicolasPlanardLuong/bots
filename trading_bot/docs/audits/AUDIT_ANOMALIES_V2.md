# Audit Forensique, Architectural et Stratégique — `revx-mm-bot` v2 (`v2-reboot`)

**Cible :** `/home/nicolas/titan-repos/bots/trading_bot` (branche `v2-reboot`, commit `d2a8687`)  
**Date de l'audit :** 2026-12-16  
**Périmètre :** Audit strictement en lecture seule du codebase `crates/revx-mm-bot/`, des spécifications (`SPEC.md`, `ARCHITECTURE.md`, `docs/revx-client.md`, `market_data/MANIFEST.json`) et des journaux d'exécution live/télémétrie (`logs/live_20261216_123142.log`, `logs/live_20261216_153408.log`, `logs/telemetry_2026-12-16_ETH-EUR.jsonl`, `logs/revx-mm-bot.pid`).  
**Frontière figée :** Aucun fichier source, de configuration ou de spécification n'a été modifié (`crates/revx-client/`, `docs/revx-client.md`, `market_data/MANIFEST.json` intactes).

---

## 1. Synthèse exécutive & Tableau récapitulatif

### 1.1 Verdict global

L'audit conjoint des journaux d'exécution réelle sur `ETH-EUR` (`live_20261216_123142.log` pendant `2,90 h` et `live_20261216_153408.log` pendant `4,17 h` sur le build courant `HEAD`) et de l'intégralité du code source Rust (`11 581` lignes avec spécifications) met en évidence **deux classes distinctes de défaillances** :

1. **Défaillances d'implémentation critiques et majeures dans le réconciliateur et le noyau de grille :**
   - Le run `live_20261216_123142.log` (`12 520` lignes, `6 367` `POST`, `5 072` `PUT`, `350` rejets `HTTP 422`, `722` fills journalisés) a subi des boucles de `POST` toutes les `~500 ms` (`3 090` intervalles `<= 600 ms` sur même slot, dont des rafales de `211` `POST` consécutifs sur `slot=86` et `190` sur `slot=97`), l'élimination totale de `BarNum(1)` côté `Buy` (`0` fill `< 0,15 EUR` côté `Buy` contre `6` côté `Sell`), `348` retournements à perte sur même slot, une perte de fills non journalisés (`-46,67 EUR / +0,0338 ETH` d'écart entre fills loggés et soldes réels) et l'absence totale de télémétrie `CancelOrder` / `heartbeat`.
   - Plus grave encore, l'analyse de `live_20261216_153408.log` (exécuté avec le code corrigé correspondant à `HEAD` `d2a8687`) démontre que **plusieurs bugs critiques persistent ou ont été introduits** :
     - **Deadlock permanent `pending_rearm` $\leftrightarrow$ `compute_skip_shift`** (`AUD-001`) : après `1797439076282`, le bot s'est figé `2,11 heures` à `grid_shift_bps=-367.00` avec `sell_bars=none` malgré `free_base=0.03753905 ETH` et un rebond de marché de `+1,71 %` (`1221,98 -> 1242,92 EUR`).
     - **Perte silencieuse de fills sur `CancelAccepted` (`HTTP 404` sur `DELETE`)** (`AUD-002`) : `159,17 EUR / -0,1287 ETH` de dérive non comptabilisée entre fills journalisés et soldes réels.
     - **Clobbering de slot par `OrderFound` obsolète et tempête d'`orphan_cleanup`** (`AUD-003`) : `1 147` annulations `orphan_cleanup`, dont `918` portaient sur des `venue_order_id` légitimement placés par le bot lui-même (parfois seulement `352 ms` plus tôt !).
     - **Churn `PUT` massif sans hystérésis de prix** (`AUD-004`) : `8 952` `PUT` dans `153408.log` (dont `3 097` sur `slot=198` et `3 058` sur `slot=199` alors que le bot était figé `200 bps` sous le marché).
     - **Verrouillage définitif d'un côté en cas de `HTTP 429`/`500` sur `CancelOrder` (`CancelingForRepost`)** (`AUD-005`) et **double-comptage de `reserved` dans `strategy_allocatable_balances`** (`AUD-006`).
2. **Fragilités structurelles intrinsèques de la stratégie v2 face à la microstructure Revolut X :**
   - L'ancre EMA 24 h (`86 400 s`) conjuguée à une grille d'à peine `±100 bps` (`1 bp`/barreau) et à l'absence d'ajustement dynamique des demi-grilles sur grille non contiguë (`AUD-008`, `AUD-009`) transforme le bot en accumulateur unidirectionnel lors de tendances de `> 1 %` tout en le poussant dans le spread (`6..11 bps` observés sur `ETH-EUR`) dès que `Buy` et `Sell` s'intercalent (`1 215` rejets `POST` dans `153408.log`).

### 1.2 Tableau récapitulatif des anomalies (`AUD-001` à `AUD-014`)

| ID | Sévérité | Couche | Nature | Titre synthétique | Référence principale | Confirmé live |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| `AUD-001` | `CRITIQUE` | `core` | `Implémentation` + `Stratégie` | Deadlock circulaire `pending_rearm` (`last_fill_price`) vs `compute_skip_shift` bloquant le rattrapage haussier (`2,1 h` de gel) | `src/core/grid.rs:172-213,251` | Oui (`153408.log`) |
| `AUD-002` | `CRITIQUE` | `reconciler` / `live` | `Implémentation` | Perte silencieuse des fills lors d'un `HTTP 404` sur `DELETE` (`CancelAccepted` sur état `Canceling`) | `src/reconciler/shadow.rs:476-498` | Oui (`123142` & `153408`) |
| `AUD-003` | `CRITIQUE` | `reconciler` | `Implémentation` | `OrderFound` résout `*slot` sans vérifier `venue_order_id`, écrasant des ordres actifs et générant des `orphan_cleanup` (`352 ms` post-`POST`) | `src/reconciler/shadow.rs:504-527` | Oui (`153408.log`) |
| `AUD-004` | `CRITIQUE` | `reconciler` / `core` | `Implémentation` + `Stratégie` | Absence d'hystérésis prix sur `ReplaceLimit` (`PUT`) : `5 072` (`123142`) et `8 952` (`153408`) remplacements pour `1 cent` de bruit | `src/reconciler/diff.rs:145-158` | Oui (`123142` & `153408`) |
| `AUD-005` | `CRITIQUE` | `reconciler` | `Implémentation` | `RateLimited429` et `TransientReadError` (`HTTP 500`) ignorés par `ShadowBook` : deadlock permanent de `Canceling`/`CancelingForRepost` | `src/reconciler/shadow.rs:174-189,798-801` | Partiel (`HTTP 500` `OrdersMutate` dans `123142`) |
| `AUD-006` | `MAJEURE` | `live` | `Implémentation` | Double-comptage ou sous-évaluation des soldes réservés dans `strategy_allocatable_balances` et `settle_local_fill` | `src/live/runner.rs:264-335` | Oui (`153408.log` `hb[0]`) |
| `AUD-007` | `MAJEURE` | `reconciler` | `Implémentation` | Boucles de `POST` toutes les `~500 ms` (`123142`) et réinitialisation/expiration prématurée de `PendingVisibility` / `PendingReconcile` (`600 ms`) | `src/reconciler/shadow.rs:562-610,674-698,724-752` | Oui (`123142` & `153408`) |
| `AUD-008` | `MAJEURE` | `core` | `Stratégie` + `Implémentation` | Formule `raw_slot_price` (`u_k \mp g_t`) et `compute_skip_shift` invalides sur grille non contiguë (`1 215` rejets `POST`) | `src/core/grid.rs:30-37,255-287` | Oui (`153408.log`) |
| `AUD-009` | `MAJEURE` | `core` | `Stratégie` | Élimination de `BarNum(1)` en `Buy` dans `123142` (`align_buy_base_down`) et asymétrie/dérive capital vs `bar_num` | `src/domain/money.rs:757-779`, `src/core/grid.rs:461-488` | Oui (`123142.log`) |
| `AUD-010` | `MAJEURE` | `core` | `Stratégie` | Retournements immédiats à perte (`348` dans `123142`), `compute_skip_shift` prématuré et rigidité de l'ancre EMA 24 h (`±100 bps`) | `src/core/grid.rs:172-213`, `src/core/anchor.rs:38-70` | Oui (`123142` & `153408`) |
| `AUD-011` | `MAJEURE` | `live` | `Implémentation` | Horodatage `now` figé en début de `tick_once` : compression de la fenêtre `600 ms` et désynchronisation du backoff `TransientReadError` | `src/live/runner.rs:217-235,442-585` | Latent / structurel |
| `AUD-012` | `MINEURE` | `live` | `Implémentation` | `PlaceLimit` sur `ErrorKind::Transient` (`408`/`500`) traité comme `PlaceRejected` (risque de double ordre) et fallback `shutdown_kill_switch` non pacé | `src/live/adapter.rs:636-643`, `src/live/runner.rs:692-716` | Latent |
| `AUD-013` | `MINEURE` | `core` / `config` / `main` | `Implémentation` | Ordre `apply_fills_and_reorder` avant `skip_shift`, `parse_dotenv` guillemets+commentaire, `main` sans argument retourne `0` | `src/core/engine.rs:151-166`, `src/config.rs:147-157`, `src/main.rs:58-60` | Latent |
| `AUD-014` | `OBSERVATION` | `SPEC` / `live` | `Implémentation` | Écarts `SPEC.md` §5.1 vs `REQ-STR-009`, gestion partielle des fills partiels, lacunes de journalisation (`123142` + erreurs `POST` muettes dans `153408`) | `SPEC.md:303`, `src/live/adapter.rs:630-635`, `src/live/runner.rs:175-188` | Oui (`123142` & `153408`) |

---

## 2. Rappel & Analyse critique de la stratégie employée

### 2.1 Formalisation mathématique complète (selon `SPEC.md`, `src/core/`, `src/domain/`)

`revx-mm-bot` v2 implémente une stratégie de tenue de marché passive **100 % agnostique aux paires** (`TradingPair { base, quote }`, résolue par `TARGET_BASE_CURRENCY` / `TARGET_FIAT_CURRENCY`), opérant à **0 % de frais maker** via des ordres limites `TimeInForce::Gtc` dotés de l'instruction `POST_ONLY` (`REQ-VEN-001`, `src/live/adapter.rs:134-153`).

1. **Validation des ticks (`REQ-STR-001`, `src/domain/types.rs:217-258`) :**  
   Un événement carnet $(t_{\text{ms}}, B_t, A_t)$ n'est accepté que si $0 < B_t < A_t$ et fini. On pose :
   $$P_t = \frac{B_t + A_t}{2}, \qquad \ell_t = \ln\left(\frac{A_t}{B_t}\right) > 0.$$
   Tout tick dégénéré ($B_t \le 0$, $A_t \le B_t$, ou côté vide) est ignoré sans mutation d'état (`src/core/engine.rs:117-122`). Si $\Delta t_{\text{ms}} = t_{\text{ms}} - t_{\max} \le 0$, l'EMA et le deadband sont gelés.

2. **Deadband glissant 60 s ($\delta_t$, `REQ-STR-002`, `src/core/deadband.rs:67-116`) :**  
   Sur la fenêtre $\mathcal{W}_t = \{\tau : t_{\text{ms}} - 60\,000 < \tau \le t_{\text{ms}}\}$ (conservant au moins le tick courant après un trou $> 60\text{ s}$, et resynchronisée par sommation de Kahan toutes les `4 096` évictions) :
   $$\delta_t = \frac{1}{|\mathcal{W}_t|} \sum_{(\tau, \ell_\tau) \in \mathcal{W}_t} \ell_\tau, \qquad \delta_0 = \ell_0.$$

3. **Ancre EMA continue 24 h gelée dans le deadband ($M_t$, `REQ-STR-003`, `src/core/anchor.rs:38-70`) :**  
   Initialisée à $M_0$ (seed optionnel) ou $P_0$. Pour $\Delta t = (t_{\text{ms}} - t_{\max,\text{prev}}) / 1000 > 0$ :
   $$M_t = \begin{cases} M_{t-1} & \text{si } \left|\ln\left(\frac{P_t}{M_{t-1}}\right)\right| \le \frac{1}{2}\delta_t, \\ M_{t-1} + \left(1 - e^{-\Delta t / 86\,400}\right)\left(P_t - M_{t-1}\right) & \text{sinon.} \end{cases}$$

4. **Grille logarithmique symétrique à 200 barreaux (`REQ-CFG-002`, `REQ-STR-004`, `src/core/grid.rs:20-37`) :**  
   Les $N = 200$ slots $k \in \{0, \dots, 199\}$ possèdent des décalages fixes espacés de $\Delta = 10^{-4}$ (`1 bp`, demi-largeur $W = 10^{-2}$ = `100 bps`) :
   $$u_k = (k - 99.5)\Delta \in [-0.00995,\; +0.00995].$$
   Avec l'espacement dynamique de demi-deadband $g_t = \max\left(0,\; \frac{1}{2}\delta_t - \frac{1}{2}\Delta\right)$ et le centre effectif $M_t^{\text{eff}} = M_t \cdot e^{\text{shift}_t}$ :
   $$p_k^{\text{raw}}(t) = \begin{cases} M_t^{\text{eff}} \cdot \exp(u_k - g_t) & \text{si } \text{side}_k = \text{Buy}, \\ M_t^{\text{eff}} \cdot \exp(u_k + g_t) & \text{si } \text{side}_k = \text{Sell}. \end{cases}$$
   Chaque slot maintient une bijection `{bar_num} <-> {1..=200}` de somme triangulaire $T_{200} = \sum_{n=1}^{200} n = 20\,100$.

5. **Optimiseur de démarrage $L_2$ (`REQ-STR-005..007`, `src/core/startup.rs:63-365`) :**  
   À partir de $c_0 = Q_0^{\text{quote}} + Q_0^{\text{base}} P_0$ et $f_{\text{base}} = (Q_0^{\text{base}} P_0)/c_0$, la somme cible côté `Sell` est $S_{\text{sell}}^* = \operatorname{round}(f_{\text{base}} \cdot 20\,100)$. L'optimiseur balaye tous les découpages contigus $K_{\text{sell}} \in \{0, \dots, 200\}$ avec $\text{shift}_0(K_{\text{sell}}) = \ln(P_0 / M_0) + (K_{\text{sell}} - 100)\Delta$, résout en $O(N \log N)$ la permutation $L_2$-optimale des poids `1..=200` via recherche dichotomique sur le multiplicateur de Lagrange entier $m \in [-200, 200]$, et minimise lexicographiquement $|S_{\text{sell}} - S_{\text{sell}}^*|$ puis $J(K_{\text{sell}}) = \frac{1}{N}\sum ((n_k - r_k)/N)^2 + 0.20 \cdot |\text{shift}_0|/W$.

6. **Dimensionnement triangulaire, règlement asymétrique et top-2 (`REQ-STR-008`, `REQ-VEN-004`, `src/core/grid.rs:353-562`, `src/domain/money.rs:730-779`) :**  
   Pour un barreau de poids $n \in \{1..=200\}$, le notionnel cible vaut :
   $$s_n = \max\left(\text{min\_quote\_size},\; \left\lfloor \frac{n \cdot c_t}{20\,100} \right\rfloor_{\text{scale}\ge 12}\right).$$
   - **Buy :** prix arrondi `RoundMode::Down` sur `price_step`, filtré par `!pending_rearm && snap_px < A_t`. Budget borné par $Q_{\text{rem}}^{\text{quote}}$, aligné vers le bas sur $\Delta_q = \text{quote\_settle\_step}$ ($b_n^{\text{settle}}$) puis sur $\Delta_b = \text{base\_step}$ (`align_buy_base_down`), avec relèvement conditionnel `+1 base_step` si troncature sous `min_quote_size` (`core/grid.rs:468-482`). Débit réglé en $\operatorname{CEIL}_{\Delta_q}(p_{\text{buy}} \cdot q_{\text{buy}})$.
   - **Sell :** prix arrondi `RoundMode::Up` sur `price_step`, filtré par `!pending_rearm && snap_px > B_t`, quantité plafonnée à $Q_{\text{rem}}^{\text{base}}$ (avec relèvement conditionnel `+1 base_step`). Crédit réglé en $\operatorname{FLOOR}_{\Delta_q}(p_{\text{sell}} \cdot q_{\text{sell}})$.
   - Au plus `ACTIVE_ORDERS_PER_SIDE = 2` ordres les plus proches de $P_t$ par côté (`MAX_STRATEGY_ACTIVE_ORDERS = 4`), sans redistribution en cas d'inéligibilité.

7. **Machine à états post-fill & décalage de grille (`REQ-STR-009..010`, `src/core/grid.rs:105-327`) :**  
   Un fill complet sur le slot $k$ bascule son côté (`Buy <-> Sell`), enregistre `last_fill_price`, active `pending_rearm = true` et retrie indépendamment les pools `bar_num` côté `Buy` et `Sell` par distance croissante à $P_t$. Aux ticks suivants, `compute_skip_shift` décale $\text{shift}_t$ par pas de $\pm \Delta = \pm 1\text{ bp}$ (borné à `10 000` pas/tick) si un slot inactif et non-rearmant se trouve du mauvais côté du BBO (`Sell < B_t` ou `Buy > A_t`), sauf conflit non contigu. Puis `update_rearm_gates` lève `pending_rearm` si le slot respecte la garde $\frac{1}{2}\delta_t$, le BBO `POST_ONLY` et `last_fill_price` (`snap_px < p_last` en Buy, `snap_px > p_last` en Sell).

---

### 2.2 Hypothèses implicites & Vulnérabilités structurelles en carnet réel

| Hypothèse implicite du modèle | Réalité observée sur Revolut X (`ETH-EUR`) | Vulnérabilité stratégique résultante |
| :--- | :--- | :--- |
| **Grille contiguë permanente** (`all Buy k < all Sell k`, `SPEC.md:189,294`) | Les fills alternés, les rejets `422` et les latences créent fréquemment des trous non contigus (`k_b > k_s`, ex. `s111 Buy` et `s107 Sell` dans `153408.log`). | `u_k - g_t` (Buy) et `u_k + g_t` (Sell) rapprochent ou croisent virtuellement les deux côtés, plaçant les ordres *dans* le spread (`POST_ONLY` `422`) et bloquant `compute_skip_shift`. |
| **Spread serré ~1–2 bps** (grille de pas `1 bp`, demi-largeur `±100 bps`) | Spread médian `ETH-EUR` de `7,45 bps` (`p10=4,48`, `p90=10,05 bps` dans `v1` ; `5..12 bps` dans `153408.log`). | Un déplacement de `1 bp` franchit rarement le spread en régime calme mais suffit, dès que $g_t$ oscille avec $\delta_t$, à déclencher des milliers de `PUT` inutiles. |
| **Fills atomiques complets uniquement** (`REQ-STR-009`) | Exécutions partielles fréquentes sur Revolut X (`350` `PUT 422` dans `123142.log`, `223` dans `153408.log`). | Un ordre partiellement exécuté puis annulé dérive l'inventaire réel par rapport à la somme des `bar_num` sans jamais basculer le slot. |
| **Latence d'indexation venue $\le 600\text{ ms}$** (`REQ-VEN-007`) | Sous charge ou après `POST`/`PUT`, la visibilité REST dépasse parfois `600 ms` (et `runner.rs` horodate avant `await`). | Faux positifs d'absence $\to$ re-`POST` en boucle (`123142`) ou annulations `orphan_cleanup` (`153408`). |
| **Retour à la moyenne rapide vs EMA 24 h** (`EMA_HORIZON_SECS = 86_400`) | Dérives intrajournalières de `-2,8 %` en `2 h` (`1256,74 -> 1221,82 EUR` dans `153408.log`). | L'ancre 24 h ne bouge presque pas (`1256,7 -> 1255,1`) ; seul `skip_shift` suit le prix, accumulant ou vidant tout un côté en une vague, avec risque de blocage si l'un des côtés s'épuise. |
| **Régime de capital naturel $c_t > 20\,100 \cdot s_{\min}$** (`REQ-CFG-005`) | Avec `min_quote_size = 0,10 EUR`, le seuil est `2 010 EUR`. Le compte est à `~2 095–2 120 EUR` (juste à la frontière !). | Dès que le marché baisse (`c_t` passe de `2120` à `2090`), les premiers barreaux (`b=1`) basculent sous/sur le fil de `0,10 EUR` et subissent l'effet de troncature ou d'arrondi asymétrique. |

---

## 3. Autopsie quantitative & Chronologie des logs du run live

### 3.1 Intégrité des fichiers de logs inspectés

| Fichier | Taille (octets) | Lignes valides / invalides | Plage `ts_ms` | Durée exacte |
| :--- | :---: | :---: | :---: | :---: |
| `logs/live_20261216_123142.log` *(prioritaire)* | `3 236 749` | `12 520` / `0` | `1797420702827 .. 1797431149486` | `10 446,659 s` (`174,11 min` = `2,90 h`) |
| `logs/live_20261216_153408.log` *(run courant `HEAD`)* | `4 397 491` *(4 374 024 à 19:43, en cours d'écriture)* | `16 185` / `0` | `1797431649212 .. 1797446669737` *(jusqu'à `1797446692461` lors de la lecture `hb[1002]`)* | `15 020,525 s` (`250,34 min` = `4,17 h`) |
| `logs/telemetry_2026-12-16_ETH-EUR.jsonl` *(v1 ref.)* | `42 404 538` | `17 034` / `0` | `1797413682362 .. 1797420670231` | `6 987,869 s` (`116,46 min` = `1,94 h`) |
| `logs/revx-mm-bot.pid` | `5` | `PID 7131` *(run `153408`; `PID 5205` était le run `123142`)* | — | — |

### 3.2 Bilan quantitatif complet de `logs/live_20261216_123142.log`

#### A. Inventaire des événements journalisés

| Catégorie d'événement | Compte | Taux / Remarques |
| :--- | :---: | :--- |
| `live startup preflight succeeded` | `1` | `free_quote=1275.57`, `free_base=0.65670598` |
| `live maker limit order accepted` (`POST` OK) | `6 367` | `31` slots distincts touchés (`78..=108`), max `4 POST/s` |
| `POST place_order rejected` | `0` | — |
| `live order replaced with new venue_order_id` (`PUT` OK) | `5 072` | Max `4 (PUT+422)/s` |
| `PUT replace rejected (HTTP 422)` | `350` | `6,45 %` des `PUT` tentés (`350 / 5 422`) |
| `confirmed full maker fill` | `722` | `365 Buy` (`0,26767345 ETH`, `342,297717 EUR` brut) / `357 Sell` (`0,21678808 ETH`, `276,916186 EUR` brut) |
| `emitting CancelOrder` | `0` | Non journalisé dans le binaire de `12:31` (`AUD-014`) |
| `HTTP 429 rate limited` | `0` | Pic observé à `5` mutations loggées/s `< CLIENT_PACING_RPS = 9` |
| `transient read failure` (`HTTP 500`) | `6` | `3` sur `MarketData`, `1` sur `OrdersRead`, `2` sur `OrdersMutate` (`1797427143773`, `1797427143877`) |
| `AmbiguousMutation` / `FatalError` / `heartbeat` | `0` / `0` / `0` | Aucun heartbeat dans ce binaire |
| Arrêt propre (`SIGINT`/`SIGTERM` + `cancel_all_orders`) | `1 + 1` | `ts_ms=1797431149439..1797431149486` (`47 ms`) |

#### B. Trajectoire des soldes, valorisation Mark-to-Market et décomposition de la perte (`123142.log`)

- **État initial (`1797420702827`) :** `free_quote = 1275.57 EUR`, `free_base = 0.65670598 ETH`.  
  En prenant comme proxy du mid initial le premier fill (`1286.62 EUR` à `t+2,8 s`) :
  $$V_0 \approx 1275.57 + 0.65670598 \times 1286.62 = 2120.50\text{ EUR}$$
  *(cohérent avec `c_0 = 2120.50` cité dans `core/grid.rs:794` ; `[HYPOTHESE]` avec le dernier mid v1 `1287.895`, $V_0 \approx 2121.34\text{ EUR}$).*
- **Flux issu des 722 fills journalisés :**
  - Achats (`365`) : `+0.26767345 ETH` / `-342.2977 EUR` (prix moyen `1278.79 EUR/ETH`).
  - Ventes (`357`) : `-0.21678808 ETH` / `+276.9162 EUR` (prix moyen `1277.36 EUR/ETH`).
  - Soldes théoriques attendus en fin de run : `quote = 1210.19 EUR`, `base = 0.70759135 ETH`.
- **Soldes réels observés au démarrage du run suivant (`153408.log` à `1797431649354`, après annulation des ordres résiduels) :**  
  `free_quote = 1163.52 EUR`, `free_base = 0.74138163 ETH`, `mid = 1256.7350 EUR` $\implies$
  $$V_{\text{end}} = 1163.52 + 0.74138163 \times 1256.7350 = 2095.24\text{ EUR}.$$
- **Écart non comptabilisé (fills/partiels non loggés) :**  
  $$\Delta Q_{\text{unlogged}} = -46.67\text{ EUR}, \qquad \Delta B_{\text{unlogged}} = +0.03379028\text{ ETH}$$
  *(correspondant à des achats nets effectués sur des ordres orphelins ou en état `Canceling` dont le fill n'a jamais été remonté à `StrategyEngine`, `AUD-002` + `AUD-007`)*.
- **Décomposition approximative du PnL (`2120.50 -> 2095.24 = -25.26 EUR`, soit `-1,19 %`) :**
  1. **Effet bêta de marché (`ETH` `-29,885 EUR/ETH`, `-2,32 %`) sur le stock initial (`0,6567 ETH`) :** `-19.63 EUR` *(benchmark 50/50 à $c_0 = 2120.50$ : `-24.62 EUR`, soit `-1,16 %`)*.
  2. **Accumulation nette d'ETH durant la baisse (`+0.08468 ETH` nets) + `348` retournements inversés à perte sur même slot :** `-5.63 EUR` par rapport au HODL du stock initial (`-0.64 EUR` vs benchmark 50/50).

#### C. Distribution des anomalies par slot dans `123142.log`

| Slot | `POST` OK | `PUT` OK | `PUT 422` | `Fills` | Pathologie dominante |
| :---: | :---: | :---: | :---: | :---: | :--- |
| `97` | `508` | `338` | `32` | `85` | Boucle `POST` `~500 ms` (`190` consécutifs) + `32` `422` + retournements |
| `85` | `668` | `188` | `0` | `1` | Boucle `POST` `~500 ms` (`189` et `124` consécutifs sans fill) |
| `99` | `521` | `215` | `28` | `54` | Boucle `POST` `~500 ms` (`152` et `88` consécutifs) |
| `98` | `454` | `253` | `25` | `61` | Boucle `POST` + retournements à perte |
| `96` | `320` | `346` | `52` | `58` | Pic de rejets `HTTP 422` (`52`) et churn `PUT` |
| `94` | `335` | `230` | `25` | `72` | `72` fills avec retournements `Buy -> Sell` à perte |
| `102` | `448` | `143` | `10` | `13` | Boucle `POST` (`150` consécutifs) |
| `103` | `87` | `500` | `5` | `5` | Churn `PUT` pur (`500` remplacements pour `5` fills) |
| `86` | `413` | `146` | `1` | `5` | Pire rafale `POST` continue : `211` `POST` en `137,23 s` |
| `90` | `328` | `203` | `20` | `30` | Boucle `POST` (`111` consécutifs) |

---

### 3.3 Chronologie causale des 5 boucles pathologiques en live

#### (a) Boucle de `POST` toutes les `~500 ms` sur un même slot (`> 360` ordres orphelins par rafale, `3 090` intervalles `<= 600 ms`)
Dans `123142.log`, `152` rafales de $\ge 5$ `POST` consécutifs sur un même slot sans aucun `PUT`/`422`/fill intermédiaire totalisent **`3 904` `POST` sur `6 367`** (`61,3 %` du volume `POST`). Extrait verbatim sur `slot=97` (`190` `POST` consécutifs entre `1797421550286` et `1797421654069`, période moyenne `546 ms`) :
```text
ts_ms=1797421550286 level=INFO target=revx_mm_bot::live::runner message=live maker limit order accepted pair=ETH-EUR slot=97 venue_order_id="6b2279ee-0464-a600-9b1b-7ec5efe55efc" client_order_id=de166d4c-3f67-42ff-ade9-f4e4bb802145
ts_ms=1797421550776 level=INFO target=revx_mm_bot::live::runner message=live maker limit order accepted pair=ETH-EUR slot=97 venue_order_id="6b2279ee-10d2-a7b2-8449-63566c34d2d6" client_order_id=5db8b7fb-9a53-4d36-b918-9618cc395189
ts_ms=1797421551263 level=INFO target=revx_mm_bot::live::runner message=live maker limit order accepted pair=ETH-EUR slot=97 venue_order_id="6b2279ef-c24e-abea-820e-a7156a9af032" client_order_id=7c7c96ff-74a6-4fd8-911c-5febb436ccc9
ts_ms=1797421551766 level=INFO target=revx_mm_bot::live::runner message=live maker limit order accepted pair=ETH-EUR slot=97 venue_order_id="6b2279ef-1370-a2a7-b9f1-f56fcafb60aa" client_order_id=21b2b0e2-7632-4bb0-9950-37cc37a7abb7
```
**Mécanisme causal :** Dans le binaire de `12:31`, dès qu'un ordre en `PendingVisibility` (ou après dépassement de `VISIBILITY_GRACE_MS = 600`) recevait `404` ou était absent de `active_orders`, le réconciliateur libérait le slot à `Idle` sans attendre confirmation `historical_orders`, déclenchant un nouveau `POST` au tick suivant (`~500 ms`), laissant l'ordre précédent vivant sur Revolut X en tant qu'ordre orphelin.  
Dans le code courant `HEAD` (`src/reconciler/shadow.rs:562-610,674-698,724-752`), la garde `PendingReconcile` atténue ce symptôme mais **ne l'élimine pas** : dès que `now >= mutated_at + 600 ms`, si `active_orders` et `historical_orders` n'ont pas encore indexé l'ordre (aggravé par `now` horodaté *avant* le round-trip HTTP, `AUD-011`), `PendingReconcile` remet le slot à `Idle`, ce qui explique en partie les `1 147` `orphan_cleanup` de `153408.log` (couplés au clobbering `OrderFound` de `AUD-003`).

#### (b) Retournements immédiats à perte (`348` dans `123142.log`) et gel sur `pending_rearm` (`153408.log`)
Extrait verbatim de `123142.log` sur `slot=94` et `slot=98` :
```text
ts_ms=1797420713638 level=INFO target=revx_mm_bot::live::runner message=confirmed full maker fill pair=ETH-EUR slot=98 side=Buy price=1286.36 base_size=0.00213781
ts_ms=1797420733632 level=INFO target=revx_mm_bot::live::runner message=confirmed full maker fill pair=ETH-EUR slot=94 side=Buy price=1285.84 base_size=0.00279194
...
ts_ms=1797420831391 level=INFO target=revx_mm_bot::live::runner message=confirmed full maker fill pair=ETH-EUR slot=94 side=Sell price=1284.31 base_size=0.00032829
...
ts_ms=1797420936135 level=INFO target=revx_mm_bot::live::runner message=confirmed full maker fill pair=ETH-EUR slot=98 side=Sell price=1284.95 base_size=0.00065618
```
Sur `slot=94`, l'achat à `1285.84` est revendu `97,8 s` plus tard à `1284.31` (`-1,53 EUR/ETH`) ; sur `slot=98`, `1286.36` est revendu à `1284.95` (`-1,41 EUR/ETH`), puis racheté à `1286.22` (`-1,27 EUR/ETH`). Au total, **`348` des retournements sur même slot** dans `123142.log` se sont exécutés à perte !  
**Cause :** Dans `123142.log`, l'écartement par $g_t$ et la barrière `last_fill_price` n'étaient pas encore actifs (ou `compute_skip_shift` décalait la grille vers le bas en entraînant les slots retournés). Inversement, lorsque la barrière `last_fill_price` a été activée dans `HEAD` (`src/core/grid.rs:196,206`), elle a créé le **deadlock total `AUD-001`** observé dans `153408.log` :
```text
ts_ms=1797439076282 level=INFO target=revx_mm_bot::live::runner message=confirmed full maker fill pair=ETH-EUR slot=199 side=Sell price=1222.25 base_size=0.00051071
ts_ms=1797439076578 level=INFO target=revx_mm_bot::live::runner message=heartbeat pair=ETH-EUR mid=1221.9800 ema_anchor=1255.1082 deadband_bps=5.309 grid_shift_bps=-367.00 buy_bars=s198:b3@1221.59,s197:b4@1221.47 sell_bars=none tracked_orders=2 free_quote=2044.25 free_base=0.03753905 equity_quote=2090.5320 fills_total=561 put_422_total=223
... (+2h07m sans aucun fill ni changement de grid_shift_bps) ...
ts_ms=1797446692461 level=INFO target=revx_mm_bot::live::runner message=heartbeat pair=ETH-EUR mid=1242.9200 ema_anchor=1253.2089 deadband_bps=6.998 grid_shift_bps=-367.00 buy_bars=s199:b2@1219.76,s198:b3@1219.64 sell_bars=none tracked_orders=2 free_quote=2044.25 free_base=0.03753905 equity_quote=2091.3180 fills_total=561 put_422_total=223
```

#### (c) Élimination mathématique de `BarNum(1)` côté `Buy` (`123142.log`)
Pour $c_0 \approx 2120.50\text{ EUR}$ et $n = 1$, $s_1 = 2120.50 / 20\,100 = 0.1054975\text{ EUR}$.  
Dans `QuoteAmount::align_buy_base_down` (`src/domain/money.rs:757-779`), la double troncature :
1. $b_1^{\text{settle}} = \lfloor 0.1054975 / 0.01 \rfloor \cdot 0.01 = 0.10\text{ EUR}$,
2. $q_{\text{buy}} = \lfloor 0.10 / (1286.62 \times 10^{-8}) \rfloor \cdot 10^{-8} = 0.00007772\text{ ETH}$,  
donne $p_{\text{buy}} \cdot q_{\text{buy}} = 1286.62 \times 0.00007772 = 0.0999961064 < 0.10 = \text{min\_quote\_size}$.  
**Preuve empirique dans `123142.log` :** Sur `365` fills `Buy`, **0** ont un notionnel `< 0,15 EUR` (minimum observé : `0.199987424 EUR`, soit `BarNum(2)`), alors que côté `Sell`, `6` fills ont un notionnel autour de `0.105 EUR` (minimum `0.1049357980 EUR`). Dans `153408.log`, après ajout du relèvement `+1 base_step` (`src/core/grid.rs:468-482`), `19` fills `Buy` `< 0,15 EUR` (min `0.1000012224 EUR`) réapparaissent.

#### (d) Churn `PUT replace_order` et cascades `HTTP 422` (`123142.log` et `153408.log`)
Extrait de `123142.log` autour d'un `422` sur `slot=96` :
```text
ts_ms=1797421384485 level=INFO target=revx_mm_bot::live::runner message=confirmed full maker fill pair=ETH-EUR slot=96 side=Sell price=1284.3 base_size=0.00016414
...
ts_ms=1797439047355 level=INFO ... live order replaced with new venue_order_id ... slot=198 ...
ts_ms=1797439049341 level=WARN ... PUT replace rejected (HTTP 422); transitioning to CancelingForRepost pair=ETH-EUR slot=198 venue_order_id="6b22be47-4501-a669-ada8-2ba779b4a34d" insufficient_funds=false
ts_ms=1797439049498 level=INFO ... emitting CancelOrder pair=ETH-EUR slot=Some(198) venue_order_id="6b22be47-4501-a669-ada8-2ba779b4a34d" reason="422_repost_cancel"
ts_ms=1797439049777 level=INFO ... confirmed full maker fill pair=ETH-EUR slot=198 side=Sell price=1222.16 base_size=0.00017021
```
*(Ci-dessus : séquence `153408.log` montrant le `422` -> `CancelingForRepost` -> `CancelOrder` -> fill ; dans `123142.log`, `350` `PUT 422` ont été journalisés, jusqu'à `52` sur le seul `slot=96`, et `5 072` `PUT` réussis dont `82` intervalles `<= 600 ms` sur le même slot et `769` `<= 1 000 ms`, réinitialisant en permanence la fenêtre de grâce.)*  
Dans `153408.log`, même avec le seuil anti-churn `1 %` sur la taille (`diff.rs:17-37`), l'absence de seuil sur le prix a provoqué **`8 952` `PUT` réussis** (dont `3 097` sur `slot=198` et `3 058` sur `slot=199` alors qu'ils restaient à `~1220 EUR`, `200 bps` sous le marché, à cause du seul bruit de `deadband_bps` dans `g_t` qui faisait osciller le centime).

#### (e) Chevauchement `OrderFound` / `Canceling` / `orphan_cleanup` et observabilité
Dans `153408.log`, `1 147` `emitting CancelOrder ... reason="orphan_cleanup"` ont été émis, dont **`918` portaient sur des `venue_order_id` précédemment acceptés dans la même session**, parfois **`352 ms`** après `PlaceAccepted` (`slot=112`, `ts=1797431792005` -> `orphan_cleanup` à `1797431792357`). Parallèlement, `1 026` `CancelOrder` pour `stale_or_out_of_top2` exposaient la perte de fills sur `HTTP 404` (`AUD-002`).

---

### 3.4 Comparaison comportementale v1 (`telemetry_2026-12-16_ETH-EUR.jsonl`) vs v2 (`123142` & `153408`)

| Métrique / Comportement | v1 (`20261216_103442_1207`) | v2-pre (`live_20261216_123142.log`) | v2-HEAD (`live_20261216_153408.log`) |
| :--- | :--- | :--- | :--- |
| Durée / Ticks | `1,94 h` (`27 783` ticks, `loop=250 ms`) | `2,90 h` *(ticks non loggés)* | `4,17 h` (`1 001` heartbeats, `0` fill sur les `2,11` dernières h) |
| Marché (`mid`, spread) | `1274,42 -> 1287,90` (`+1,06 %`), spread médian `7,45 bps` (`p10=4,48`, `p90=10,05`) | `~1286,62 -> ~1256,74` (`-2,32 %`) | `1256,74 -> 1242,92` (`-1,10 %`), spread `~5..12 bps` |
| `POST` / `PUT` / `Cancel` | `487` `POST`, `2 303` `PUT`, `97` `Cancel` (`min_quote_dwell_ms=2500`) | `6 367` `POST`, `5 072` `PUT`, `Cancel` non loggé | `1 943` `POST` (`1 215` rejetés !), `8 952` `PUT`, `2 282` `Cancel` (`1 147` orphelins) |
| Fills / Écart bilanciel | `211` fills (`0` écart signalé, `venue_heals=0`) | `722` fills (`-46,67 EUR / +0,0338 ETH` non loggés) | `561` fills (`+159,17 EUR / -0,1287 ETH` non loggés) |
| PnL vs Benchmark | `equity: 2114,21 -> 2121,29` (`+0,335 %` vs HODL `+0,529 %`, `maker_alpha=-19,4 bps`) | `~2120,50 -> 2095,24` (`-25,26 EUR`, `-1,19 %` vs 50/50 `-1,16 %`) | `2095,24 -> 2091,32` (`-3,92 EUR`, `-0,19 %` vs 50/50 `-0,55 %` mais gelé `2,1 h`) |
| Rejets / `422` | `rejections=0` | `350` `PUT 422`, `0` `POST` rejetés | `223` `PUT 422`, `1 215` `POST` rejetés |
| Régression / Persistance | v1 utilisait un `min_quote_dwell_ms=2500 ms` et des lots avec `base_profit_margin_bps` + `ma_deadband=0.01`, évitant les retournements à perte et le churn `PUT < 2,5 s`. | v2 a perdu le dwell minimum (`2,5 s` -> `0 ms`), perdu la réconciliation de fills sur `Cancel`, et souffert des boucles `POST` `500 ms` + pertes sur retournements. | v2-HEAD a corrigé `BarNum(1)` et l'anti-churn taille `1 %`, mais introduit le gel `pending_rearm`, `1 215` rejets `POST` (grille non contiguë) et `1 147` `orphan_cleanup`. |

---

## 4. Catalogue exhaustif des anomalies & bugs (`AUD-001` à `AUD-014`)

*(Note méthodologique : l'ensemble des références `fichier:lignes` ci-dessous porte sur l'arbre courant `HEAD` `d2a8687`. Lorsque l'événement provient du run antérieur `live_20261216_123142.log`, l'écart éventuel avec `HEAD` est explicitement précisé.)*

### AUD-001 — Deadlock circulaire entre `pending_rearm` (`last_fill_price`) et `compute_skip_shift`
- **Sévérité :** `CRITIQUE` | **Couche :** `core` | **Nature :** `Implémentation` + `Stratégie`
- **Référence :** `crates/revx-mm-bot/src/core/grid.rs:172-213` ([`grid.rs#L172-L213`](file:///home/nicolas/titan-repos/bots/trading_bot/crates/revx-mm-bot/src/core/grid.rs#L172-L213), `GridSlots::update_rearm_gates`), `crates/revx-mm-bot/src/core/grid.rs:246-264` ([`grid.rs#L246-L264`](file:///home/nicolas/titan-repos/bots/trading_bot/crates/revx-mm-bot/src/core/grid.rs#L246-L264), `compute_skip_shift`)
- **Condition de déclenchement :** Après un fill `Buy` à prix $p_{\text{last}}$, le slot $k$ bascule en `Sell` avec `pending_rearm = true`. Si le marché baisse puis décale `shift_ln` vers le bas (ou atteint `K_sell = 0` actif), les slots `Sell` restants sont tous `pending_rearm == true` (avec $p_k^{\text{snap}} < p_{\text{last}}$) et exclus de `compute_skip_shift`.
- **Preuve code & log :**
  - `src/core/grid.rs:251` : `if active_mask.is_active(idx) || slot.pending_rearm { continue; }` $\implies$ `min_inactive_sell_k` devient `None`, empêchant à jamais tout décalage haussier (`+1 bp`).
  - `src/core/grid.rs:202-209` : `update_rearm_gates` exige `snap_px > tick.best_bid()` ET `snap_px > last_fill_price` pour lever `pending_rearm`. Sans décalage haussier, `snap_px` reste bloqué sous le marché et sous `last_fill_price`.
  - `logs/live_20261216_153408.log` (`ts_ms=1797439076578` à `1797446692461`, `2,11 h`) : `mid` remonte de `1221.98` à `1242.92` (`+1,71 %`), tandis que `grid_shift_bps` reste figé à `-367.00`, `sell_bars=none` (malgré `free_base=0.03753905`) et `buy_bars=s199:b2@1219.76,s198:b3@1219.64`.
- **Impact :** Paralysie totale et permanente d'un côté du carnet (aucun fill pendant $> 2\text{ h}$ en live) et incapacité à suivre un retournement de tendance.

### AUD-002 — Perte silencieuse de fills lors d'un `HTTP 404` sur `DELETE /1.0/orders/{id}` (`CancelAccepted` sur `Canceling`)
- **Sévérité :** `CRITIQUE` | **Couche :** `reconciler` / `live` | **Nature :** `Implémentation`
- **Référence :** `crates/revx-mm-bot/src/reconciler/shadow.rs:476-498` ([`shadow.rs#L476-L498`](file:///home/nicolas/titan-repos/bots/trading_bot/crates/revx-mm-bot/src/reconciler/shadow.rs#L476-L498), `ShadowBook::apply_event` branche `CancelAccepted`), `crates/revx-mm-bot/src/live/adapter.rs:751-757` ([`adapter.rs#L751-L757`](file:///home/nicolas/titan-repos/bots/trading_bot/crates/revx-mm-bot/src/live/adapter.rs#L751-L757))
- **Condition de déclenchement :** Tout ordre en état `ShadowOrderState::Canceling` (`stale_or_out_of_top2`, `1 026` occurrences dans `153408.log`) qui est exécuté sur Revolut X juste avant l'arrivée de `DELETE /1.0/orders/{id}`.
- **Preuve code & log :**
  - `adapter.rs:751-757` convertit `HTTP 404` sur `cancel_order` en `VenueEvent::CancelAccepted`.
  - `shadow.rs:484-496` n'émet `QueryOrder` + `QueryBalances` **que** si `was_repost` (`CancelingForRepost`). Sur `Canceling`, il efface directement `self.slots[k] = None` sans jamais vérifier si l'ordre a été exécuté (`filled_base_size`) !
  - Prouvé par les bilans d'inventaire non expliqués : `-46,67 EUR / +0,03379028 ETH` dans `123142.log` et `+159,1745 EUR / -0,12868792 ETH` dans `153408.log`.
- **Impact :** Désynchronisation durable entre `GridSlots` (le slot ne bascule jamais, `last_fill_price` et `bar_num` restent faux), soldes locaux obsolètes et violation de l'invariant de réconciliation `REQ-EXEC-001` / `REQ-STR-009`.

### AUD-003 — `OrderFound` résout `(*slot)` sans vérifier `venue_order_id`, écrasant des ordres actifs et provoquant `1 147` `orphan_cleanup`
- **Sévérité :** `CRITIQUE` | **Couche :** `reconciler` | **Nature :** `Implémentation`
- **Référence :** `crates/revx-mm-bot/src/reconciler/shadow.rs:504-527` ([`shadow.rs#L504-L527`](file:///home/nicolas/titan-repos/bots/trading_bot/crates/revx-mm-bot/src/reconciler/shadow.rs#L504-L527), `OrderFound`), `crates/revx-mm-bot/src/reconciler/shadow.rs:334-394` ([`shadow.rs#L334-L394`](file:///home/nicolas/titan-repos/bots/trading_bot/crates/revx-mm-bot/src/reconciler/shadow.rs#L334-L394), `apply_snapshot_to_slot`)
- **Condition de déclenchement :** Un `QueryOrder { slot, venue_order_id: old_vid }` reste en attente dans `pending_follow_ups` (ou arrive tardivement) après que `slot` a déjà été libéré et réutilisé pour un nouvel ordre `new_vid`.
- **Preuve code & log :**
  - `shadow.rs:505` : `let resolved = (*slot).or_else(...)` privilégie le numéro de slot sans vérifier que `self.slots[k]` porte toujours `snapshot.venue_order_id`. `apply_snapshot_to_slot` voit `!snap.is_active` sur l'ancien ordre clos et exécute `self.slots[k] = None` (`shadow.rs:392`), détruisant le suivi du nouvel ordre actif !
  - `logs/live_20261216_153408.log` : `slot=112` reçoit `PlaceAccepted` à `1797431792005` (`6b22a1ef-9245...`) et se fait annuler comme `orphan_cleanup` **`352 ms` plus tard** à `1797431792357` ; `918` des `1 147` `orphan_cleanup` portent sur des IDs préalablement acceptés par le bot.
- **Impact :** Annulation automatique d'ordres légitimes en cours de vie, rafales de re-`POST` inutiles et gaspillage de quota `OrdersMutate`.

### AUD-004 — Churn massif de `PUT replace_order` par absence d'hystérésis sur le prix
- **Sévérité :** `CRITIQUE` | **Couche :** `reconciler` / `core` | **Nature :** `Implémentation` + `Stratégie`
- **Référence :** `crates/revx-mm-bot/src/reconciler/diff.rs:145-158` ([`diff.rs#L145-L158`](file:///home/nicolas/titan-repos/bots/trading_bot/crates/revx-mm-bot/src/reconciler/diff.rs#L145-L158)), [`SPEC.md#L341`](file:///home/nicolas/titan-repos/bots/trading_bot/SPEC.md#L341)
- **Condition de déclenchement :** Toute variation de `1` tick (`0,01 EUR` = `0,08 bps` à `1220 EUR`) de `intent.price`, y compris lorsqu'elle est induite uniquement par le bruit de la moyenne glissante 60 s `deadband_bps` dans `g_t` ou par la décroissance de l'EMA sur des ordres situés à `200 bps` du marché.
- **Preuve code & log :**
  - `diff.rs:145-148` applique `is_sub_1pct_size_change` uniquement si `intent.price == order.price`. Toute différence de `0,01 EUR` déclenche `ReplaceLimit` (`PUT`).
  - `logs/live_20261216_153408.log` : `8 952` `PUT` réussis dont `3 097` sur `slot=198` et `3 058` sur `slot=199` entre `1797439076578` et `1797446692461` alors que `grid_shift_bps` était constant à `-367.00` et le prix à `~1220 EUR` (contre `mid=1242.92`). Dans `123142.log` : `5 072` `PUT` (`500` sur `slot=103` pour `5` fills).
- **Impact :** Réinitialisation permanente de `mutated_at` (maintenant les ordres en `PendingVisibility`), perte de priorité file sur le carnet, hausse des rejets `HTTP 422` et surconsommation de la bande passante API.

### AUD-005 — `RateLimited429` et `TransientReadError` (`HTTP 500`) sur `OrdersMutate` figent définitivement `Canceling` / `CancelingForRepost`
- **Sévérité :** `CRITIQUE` | **Couche :** `reconciler` | **Nature :** `Implémentation`
- **Référence :** `crates/revx-mm-bot/src/reconciler/shadow.rs:174-189` ([`shadow.rs#L174-L189`](file:///home/nicolas/titan-repos/bots/trading_bot/crates/revx-mm-bot/src/reconciler/shadow.rs#L174-L189)), `crates/revx-mm-bot/src/reconciler/shadow.rs:798-801` ([`shadow.rs#L798-L801`](file:///home/nicolas/titan-repos/bots/trading_bot/crates/revx-mm-bot/src/reconciler/shadow.rs#L798-L801)), `crates/revx-mm-bot/src/live/adapter.rs:721-727` ([`adapter.rs#L721-L727`](file:///home/nicolas/titan-repos/bots/trading_bot/crates/revx-mm-bot/src/live/adapter.rs#L721-L727))
- **Condition de déclenchement :** `cancel_order` (`DELETE`) reçoit `HTTP 429` (`RateLimited`) ou `HTTP 500`/`408` (`Transient`).
- **Preuve code & log :**
  - `shadow.rs:181-187` bascule le slot en `Canceling` **avant** l'appel HTTP. Si `execute_command` renvoie `RateLimited429` ou `TransientReadError` (`adapter.rs:746-750,771-777`), `shadow.rs:798-801` ne fait **rien** (`{}`).
  - Dans `diff.rs:107-111`, `Canceling` et `CancelingForRepost` ne réémettent jamais `CancelOrder` ; dans `shadow.rs:375-378` et `693`, `ActiveOrdersReport` ignore `Canceling`/`CancelingForRepost` ; et dans `diff.rs:179-196`, un seul slot en `CancelingForRepost` bloque tout `PlaceLimit` sur l'intégralité du côté (`Buy` ou `Sell`).
  - Des `HTTP 500` sur `OrdersMutate` se sont réellement produits en live dans `123142.log` (`ts_ms=1797427143773` et `1797427143877`).
- **Impact :** Fuite permanente de slot (jusqu'à épuisement du quota `2` ordres/côté) ou blocage complet et irréversible d'un côté du carnet jusqu'au redémarrage du processus.

### AUD-006 — Double-comptage et désynchronisation des soldes dans `strategy_allocatable_balances` et `settle_local_fill`
- **Sévérité :** `MAJEURE` | **Couche :** `live` | **Nature :** `Implémentation`
- **Référence :** `crates/revx-mm-bot/src/live/runner.rs:264-335` ([`runner.rs#L264-L335`](file:///home/nicolas/titan-repos/bots/trading_bot/crates/revx-mm-bot/src/live/runner.rs#L264-L335))
- **Condition de déclenchement :** À chaque placement/annulation entre deux `QueryBalances`, `latest_balances.free_*` et `latest_balances.reserved_*` ne sont pas ajustés localement, mais additionnés à `reconciler.reserved_bot_balances()`.
- **Preuve code & log :**
  - Si `latest_balances.reserved_quote == 0` (cas normal après startup ou quand aucun `422` n'a déclenché `QueryBalances`), la branche `else` (`runner.rs:317-319`) retourne `bot_res.reserved_quote` en plus de `free_quote`, **comptant deux fois** le capital réservé par les ordres ouverts !
  - **Preuve directe dans `153408.log` (`hb[0]`, `ts_ms=1797431649354`) :** avec `free_quote=1163.52`, `free_base=0.74138163`, `mid=1256.7350` et `tracked_orders=1`, la vraie équité vaut `2095.2403 EUR`, mais le heartbeat affiche `equity_quote=2096.5902` (`+1.35 EUR` = notionnel du premier ordre `s99:b13@1256` compté en double).
  - Inversement, après un `QueryBalances` provoqué par un `422` (`free_quote` réduit, `reserved_quote > 0`), une annulation `CancelOrder` ultérieure réduit `bot_res` sans recréditer `latest_balances.free_quote`, sous-évaluant le capital disponible.
- **Impact :** Dimensionnement faussé des barreaux (`c_t` gonflé ou sous-évalué) et erreurs de disponibilité pouvant mener à des rejets `insufficient_funds`.

### AUD-007 — Boucles de `POST` toutes les `~500 ms` (`123142`) et fenêtre `600 ms` insuffisante en `PendingReconcile` (`HEAD`)
- **Sévérité :** `MAJEURE` | **Couche :** `reconciler` | **Nature :** `Implémentation`
- **Référence :** `crates/revx-mm-bot/src/reconciler/shadow.rs:562-610` ([`shadow.rs#L562-L610`](file:///home/nicolas/titan-repos/bots/trading_bot/crates/revx-mm-bot/src/reconciler/shadow.rs#L562-L610)), `crates/revx-mm-bot/src/reconciler/shadow.rs:674-698` ([`shadow.rs#L674-L698`](file:///home/nicolas/titan-repos/bots/trading_bot/crates/revx-mm-bot/src/reconciler/shadow.rs#L674-L698)), `crates/revx-mm-bot/src/reconciler/shadow.rs:724-752` ([`shadow.rs#L724-L752`](file:///home/nicolas/titan-repos/bots/trading_bot/crates/revx-mm-bot/src/reconciler/shadow.rs#L724-L752)), `crates/revx-mm-bot/src/config.rs:70` ([`config.rs#L70`](file:///home/nicolas/titan-repos/bots/trading_bot/crates/revx-mm-bot/src/config.rs#L70))
- **Condition de déclenchement :** Latence d'indexation Revolut X dépassant `VISIBILITY_GRACE_MS = 600 ms` après `POST` ou `PUT`.
- **Preuve code & log :**
  - Dans `123142.log`, l'absence de `PendingReconcile` bloquante a engendré `152` rafales de $\ge 5$ `POST` consécutifs sur le même slot (`3 904` `POST`, intervalles médians de `~500 ms` : `slot=86` `211` `POST`, `slot=97` `190` `POST`, `slot=85` `189` `POST`), saturant le carnet d'ordres orphelins.
  - Dans `HEAD` (`shadow.rs:569,680,737`), lorsque `OrderNotFound404` survient à `>= 600 ms`, `PendingReconcile` conserve `since = mutated_at` (donc déjà hors grâce !). Une seule paire `ActiveOrdersReport` + `HistoricalLookupReport(None)` suffit alors à exécuter `self.slots[k] = None` dès `650–800 ms`, recréant un nouveau `POST` et un orphelin (`229` `orphan_cleanup` dans `153408.log` sur IDs non préalablement tracés ou expirés `[HYPOTHESE]`).
- **Impact :** Création d'ordres orphelins sur Revolut X et exposition involontaire au marché jusqu'à la purge `5 s` suivante.

### AUD-008 — `raw_slot_price` (`u_k \mp g_t`) et `compute_skip_shift` invalides sur grille non contiguë (`1 215` rejets `POST`)
- **Sévérité :** `MAJEURE` | **Couche :** `core` | **Nature :** `Stratégie` + `Implémentation`
- **Référence :** `crates/revx-mm-bot/src/core/grid.rs:30-37` ([`grid.rs#L30-L37`](file:///home/nicolas/titan-repos/bots/trading_bot/crates/revx-mm-bot/src/core/grid.rs#L30-L37)), `crates/revx-mm-bot/src/core/grid.rs:243-287` ([`grid.rs#L243-L287`](file:///home/nicolas/titan-repos/bots/trading_bot/crates/revx-mm-bot/src/core/grid.rs#L243-L287)), [`SPEC.md#L187-L189`](file:///home/nicolas/titan-repos/bots/trading_bot/SPEC.md#L187-L189)
- **Condition de déclenchement :** Dès qu'au moins un slot `Buy` occupe un indice supérieur à un slot `Sell` ($k_b > k_s$) après des fills alternés.
- **Preuve code & log :**
  - `raw_slot_price` soustrait `gap_ln = 0.5*(delta_t - 1 bp)` aux `Buy` et l'ajoute aux `Sell`. Si `k_b > k_s` avec $k_b - k_s \le 7$ (ex. `k_b=111, k_s=107` observé dans `153408.log` à `1797431754488` : `buy_bars=s111@1254.02`, `sell_bars=s107@1254.30` sous `deadband=7.148 bps`), le décalage `u_k - g_t` place les `Buy` **à l'intérieur du spread** juste sous $A_t$ (et si $k_b - k_s \ge 8$, au-dessus des `Sell` !).
  - La moindre micro-baisse de $A_t$ pendant les `250 ms` de boucle provoque un rejet `POST_ONLY` (`HTTP 422`, `insufficient_funds=false`), expliquant les **`1 215` `POST place_order rejected`** de `153408.log` (ex. `10+` rejets consécutifs sur `slot=111` à `1797431754..1797431760`).
  - Simultanément, `compute_skip_shift` (`grid.rs:276-287`) gèle tout décalage dès que `k_b > k_s` et que les deux côtés mordent le BBO.
- **Impact :** Pluie de rejets `POST_ONLY`, auto-croisement virtuel de la grille et blocage intermittent du suivi de tendance.

### AUD-009 — Élimination de `BarNum(1)` côté `Buy` (`123142`) et non-conservation poids/inventaire
- **Sévérité :** `MAJEURE` | **Couche :** `domain` / `core` | **Nature :** `Implémentation` (`123142`) + `Stratégie` (`HEAD`)
- **Référence :** `crates/revx-mm-bot/src/domain/money.rs:757-779` ([`money.rs#L757-L779`](file:///home/nicolas/titan-repos/bots/trading_bot/crates/revx-mm-bot/src/domain/money.rs#L757-L779)), `crates/revx-mm-bot/src/core/grid.rs:461-488` ([`grid.rs#L461-L488`](file:///home/nicolas/titan-repos/bots/trading_bot/crates/revx-mm-bot/src/core/grid.rs#L461-L488))
- **Condition de déclenchement :** Régime de capital proche de $20\,100 \cdot \text{min\_quote\_size}$ ($c_0 \approx 2120.50\text{ EUR}$, $s_1 = 0.1055\text{ EUR}$, `min_quote_size = 0.10 EUR`, `quote_settle_step = 0.01 EUR`).
- **Preuve code & log :**
  - Dans `123142.log`, l'arrondi vers le bas sur `0.01 EUR` (`0.1055 -> 0.10`) puis sur `base_step` (`1e-8`) produisait $p_{\text{buy}} q_{\text{buy}} \approx 0.099997 < 0.10$, rejetant systématiquement `BarNum(1)` côté `Buy` (`0` fill `Buy < 0,15 EUR` dans `123142.log`).
  - Même avec le lift `+1 base_step` dans `HEAD` (`grid.rs:468-482`), le notionnel de tête (`0.10 EUR`) et les arrondis asymétriques (`CEIL` vs `FLOOR`) + relèvement `max(min_quote_size, ...)` créent une divergence cumulative entre la fraction d'inventaire réelle et la somme $\sum_{k \in \text{Sell}} n_k$, contribuant à l'épuisement prématuré de tous les slots `Sell` alors qu'il reste `0.0375 ETH` (`46.6 EUR`) en portefeuille (`153408.log`).
- **Impact :** Asymétrie d'exécution en `123142` et désalignement progressif entre grille virtuelle et stock réel en `HEAD`.

### AUD-010 — Fragilité stratégique : retournements à perte (`348` en `123142`), pas `1 bp` vs spread `7,5 bps` et ancre EMA 24 h
- **Sévérité :** `MAJEURE` | **Couche :** `core` | **Nature :** `Stratégie`
- **Référence :** `crates/revx-mm-bot/src/config.rs:34-40` ([`config.rs#L34-L40`](file:///home/nicolas/titan-repos/bots/trading_bot/crates/revx-mm-bot/src/config.rs#L34-L40)), `crates/revx-mm-bot/src/core/anchor.rs:38-70` ([`anchor.rs#L38-L70`](file:///home/nicolas/titan-repos/bots/trading_bot/crates/revx-mm-bot/src/core/anchor.rs#L38-L70)), `crates/revx-mm-bot/src/core/grid.rs:231-327` ([`grid.rs#L231-L327`](file:///home/nicolas/titan-repos/bots/trading_bot/crates/revx-mm-bot/src/core/grid.rs#L231-L327))
- **Condition de déclenchement :** Mouvement directionnel $> 1\%$ (`ETH-EUR` `-2,32 %` dans `123142` ; `-2,8 %` dans `153408`) sous spread réel `5..11 bps`.
- **Preuve code & log :**
  - Dans `123142.log`, l'absence d'écartement réel et l'effet de `compute_skip_shift` ont généré `348` allers-retours perdants sur même slot (`slot=94` : Buy `1285.84` -> Sell `1284.31`).
  - Dans `153408.log`, en `2,06 h`, l'EMA 24 h n'a bougé que de `1256.735 -> 1255.08` (`-13 bps`) pour un marché à `1221.82` (`-278 bps`), forçant `skip_shift` à `-367 bps` et vidant `95 %` du stock `ETH` (`0.7414 -> 0.0375 ETH`) juste avant le rebond.
- **Impact :** Sélection adverse en tendance (vente de tout l'inventaire au plus bas ou achat jusqu'à épuisement du cash) sans mécanisme de skew d'inventaire ni d'élargissement adaptatif du pas de grille.

### AUD-011 — Horodatage `now` figé en début de `tick_once` et backoff `TransientReadError` couplé
- **Sévérité :** `MAJEURE` | **Couche :** `live` | **Nature :** `Implémentation`
- **Référence :** `crates/revx-mm-bot/src/live/runner.rs:217-245` et `crates/revx-mm-bot/src/live/runner.rs:432-586` ([`runner.rs#L432-L586`](file:///home/nicolas/titan-repos/bots/trading_bot/crates/revx-mm-bot/src/live/runner.rs#L432-L586))
- **Condition de déclenchement :** Toute latence HTTP (`150–400 ms` sur `poll_book_tick` + `execute_command` en série) ou erreur `TransientReadError` sur `OrdersMutate`/`OrdersRead`.
- **Preuve code :**
  - `run_until_shutdown` (`runner.rs:666`) échantillonne `now` une seule fois avant `tick_once`. Tous les `VenueEvent` produits après `await` (`runner.rs:570`) reçoivent `at: now` antérieur à la réponse réelle, amputant `VISIBILITY_GRACE_MS = 600 ms` de la durée des appels HTTP.
  - Tout `PlaceAccepted`/`ReplaceAccepted`/`CancelAccepted` passe dans `_ => { self.read_retry_attempt = 0; }` (`runner.rs:243-245`), réinitialisant le compteur de backoff exponentiel des lectures ; inversement, un `HTTP 500` sur `OrdersMutate` incrémente `read_retry_attempt` et bloque `MarketData` (`runner.rs:442`).
  - Par ailleurs, lors d'un fill en attente sans nouveau book (`runner.rs:474-496`), `effective_tick` réinjecte l'ancien `last_book_tick` avec `step_ts = now`, polluant `DeadbandWindow` avec un spread périmé.
- **Impact :** Raccourcissement effectif de la grâce `600 ms`, couplage indésirable des backoffs entre familles et biais ponctuel du deadband.

### AUD-012 — Risque de double ordre sur `PlaceLimit` `Transient` (`408`/`500`) et `shutdown_kill_switch` non pacé
- **Sévérité :** `MINEURE` | **Couche :** `live` | **Nature :** `Implémentation`
- **Référence :** `crates/revx-mm-bot/src/live/adapter.rs:636-643` ([`adapter.rs#L636-L643`](file:///home/nicolas/titan-repos/bots/trading_bot/crates/revx-mm-bot/src/live/adapter.rs#L636-L643)), `crates/revx-mm-bot/src/live/runner.rs:692-716` ([`runner.rs#L692-L716`](file:///home/nicolas/titan-repos/bots/trading_bot/crates/revx-mm-bot/src/live/runner.rs#L692-L716))
- **Preuve code :**
  - `adapter.rs:636-643` mappe `ErrorKind::Transient` (`HTTP 408`, `500`, `505+`) sur `place_order` en `PlaceRejected`, libérant immédiatement le slot (`shadow.rs:470`) au lieu de passer en `PendingReconcile` (or un `HTTP 408` ou `500` tardif peut survenir après acceptation côté matching engine).
  - `runner.rs:700-715` enchaîne des `CancelOrder` en rafale sans `tokio::time::sleep(112 ms)` si `cancel_all_orders()` échoue en fallback de shutdown.
- **Impact :** Risque latent d'ordre dupliqué en cas de `HTTP 408/500` sur `POST` et risque de `429` lors d'une procédure de kill-switch d'urgence.

### AUD-013 — Ordre d'exécution dans `StrategyEngine::step`, parseur `.env` et `main` sans argument
- **Sévérité :** `MINEURE` | **Couche :** `core` / `config` / `main` | **Nature :** `Implémentation`
- **Référence :** `crates/revx-mm-bot/src/core/engine.rs:151-166` ([`engine.rs#L151-L166`](file:///home/nicolas/titan-repos/bots/trading_bot/crates/revx-mm-bot/src/core/engine.rs#L151-L166)), `crates/revx-mm-bot/src/config.rs:147-157` ([`config.rs#L147-L157`](file:///home/nicolas/titan-repos/bots/trading_bot/crates/revx-mm-bot/src/config.rs#L147-L157)), `crates/revx-mm-bot/src/main.rs:58-60` ([`main.rs#L58-L60`](file:///home/nicolas/titan-repos/bots/trading_bot/crates/revx-mm-bot/src/main.rs#L58-L60)), `crates/revx-mm-bot/src/domain/money.rs:579-583` ([`money.rs#L579-L583`](file:///home/nicolas/titan-repos/bots/trading_bot/crates/revx-mm-bot/src/domain/money.rs#L579-L583))
- **Preuve code :**
  - `engine.rs:152-153` appelle `apply_fills_and_reorder` avec `eff_center_pre` (avant `compute_skip_shift`), de sorte que les poids `bar_num` sont triés sur l'ancien décalage lors d'un tick combinant fill et saut de prix.
  - `config.rs:147-157` : une valeur entre guillemets suivie d'un commentaire en fin de ligne (`KEY="ETH" # cmt`) conserve les guillemets littéraux et échoue ensuite dans `TradingPair::try_new`.
  - `main.rs:58-60` : invoquer le binaire sans argument retourne `ExitCode::SUCCESS` (`0`) au lieu de signaler `ConfigError::MissingSubcommand`.
  - `money.rs:579-583` : `snap_from_raw_f64` divise en `f64` (`raw_px / step_f`) avant `.floor()`/`.ceil()`, vulnérable à `1 ULP` près d'un multiple exact.
- **Impact :** Défauts mineurs de cohérence, d'ergonomie CLI et de précision aux bornes exactes.

### AUD-014 — Lacunes d'observabilité, écarts `SPEC.md` et gestion des fills partiels
- **Sévérité :** `OBSERVATION` | **Couche :** `SPEC` / `live` / `reconciler` | **Nature :** `Implémentation` + `Stratégie`
- **Référence :** [`SPEC.md#L303`](file:///home/nicolas/titan-repos/bots/trading_bot/SPEC.md#L303), `crates/revx-mm-bot/src/live/adapter.rs:348-352` et `crates/revx-mm-bot/src/live/adapter.rs:630-635` ([`adapter.rs#L630-L635`](file:///home/nicolas/titan-repos/bots/trading_bot/crates/revx-mm-bot/src/live/adapter.rs#L630-L635)), `crates/revx-mm-bot/src/live/runner.rs:175-188` ([`runner.rs#L175-L188`](file:///home/nicolas/titan-repos/bots/trading_bot/crates/revx-mm-bot/src/live/runner.rs#L175-L188)), `crates/revx-mm-bot/src/reconciler/shadow.rs:387-393` ([`shadow.rs#L387-L393`](file:///home/nicolas/titan-repos/bots/trading_bot/crates/revx-mm-bot/src/reconciler/shadow.rs#L387-L393))
- **Preuve code & log :**
  - `SPEC.md` §5.1 ligne 303 omet le critère `last_fill_price` explicité dans `REQ-STR-009` §2 (`SPEC.md:276-278`).
  - Dans `123142.log`, ni `CancelOrder` ni les heartbeats périodiques n'étaient émis ; dans `HEAD` (`153408.log`), `PlaceRejected` (`1 215` occurrences) ne journalise ni la raison exacte de Revolut X (`err`) ni le `(price, base_size)` tenté, rendant impossible de distinguer un `POST_ONLY` cross d'une taille minimale sans recalcul externe.
  - `adapter.rs:348-352` replie un champ `state`/`status` manquant vers `"active"` (`is_active = true`), et `shadow.rs:389-392` jette les fills partiels (`0 < filled < original`) d'un ordre annulé sans notifier `StrategyEngine`.
- **Impact :** Diagnostic aveugle en production et dérive lente d'inventaire sur fills partiels annulés.

---

## 5. Angles morts du simulateur (`src/sim/`) et des tests

La suite de tests exécutée sur `titan` (`cargo test --workspace`) passe à 100 % (**`33` tests passés, `0` échoué, `1` ignoré** dans `revx-mm-bot` ; **`10` passés, `0` échoué, `2` ignorés** dans `revx-client`), et le replay offline couvre `1 245 790` ticks `market_data_v1`. Ces vérifications n'ont capturé aucune des défaillances critiques ci-dessus pour **6 raisons précises** :

1. **Absence totale de `OrderReconciler` et de latence asynchrone dans `src/sim/` :**  
   `run_simulation` (`src/sim/mod.rs:140-228`) et `SimExchange::apply_desired_book` (`src/sim/exchange.rs:130-220`) réinitialisent et ré-allouent instantanément (`0 ms`) les `<= 4` ordres à chaque tick sans `PendingVisibility`, sans `PUT`, sans `422`, sans `404`, sans `PendingReconcile` et sans `orphan_cleanup`. Toute la couche `src/reconciler/` (`1 857` lignes) est **strictement invisible** au simulateur.
2. **Modèle `StrictCross` purement binaire sans fills partiels (`src/sim/exchange.rs:58-126`) :**  
   `step_strict_cross` n'exécute que des fills complets (`100 %`) lorsque $A_t < p_{\text{buy}}$ ou $B_t > p_{\text{sell}}$ (zéro fill au contact). Les rejets `HTTP 422` pour fill partiel, l'état `CancelingForRepost` et la dérive de fills partiels annulés ne sont jamais simulés.
3. **Jeu de données `market_data_v1` sur `BTC-EUR` et capital par défaut `10 000` :**  
   `market_data/MANIFEST.json` indexe uniquement `BTC-EUR` (`2026-11-30` à `2026-12-11`), et `default_50_50_portfolio` (`src/sim/mod.rs:97-110`) démarre à `10 000`, soit ~`4,7×` le capital live `ETH-EUR` (`~2 120 EUR`) où $s_1 \approx 0.1055\text{ EUR}$ frôle `min_quote_size = 0.10 EUR`.
4. **Tests `wiremock` limités à un tick isolé (`src/live/runner.rs:786-912`, `src/live/adapter.rs:942-1180`) :**  
   Aucun test `wiremock` ne simule une séquence multi-ticks avec `ActiveOrdersReport` omettant un ordre pendant `> 600 ms`, ni un `QueryOrder` retardé retournant `OrderFound` sur un slot déjà réaffecté (`AUD-003`), ni un `CancelAccepted` consécutif à un `404` sur un ordre `Canceling` déjà exécuté (`AUD-002`), ni une erreur `429`/`500` sur `CancelOrder` (`AUD-005`).
5. **Tests unitaires de `core/grid.rs` limités à des sauts synthétiques courts (`src/core/grid.rs:623-735`) :**  
   Le test `skip_shift_respects_...` vérifie qu'un slot `pending_rearm` n'induit pas de shift sur un tick donné, mais ne teste jamais la boucle sur un cycle **baisse $\to$ shift négatif $\to$ rebond**, qui déclenche le verrouillage permanent `AUD-001`.
6. **Absence de répertoire `crates/revx-mm-bot/tests/` :**  
   L'ensemble des `34` tests du crate sont des tests unitaires/mock inline (`#[cfg(test)]`) ; aucun test d'intégration end-to-end ne rejoue de logs ou de scénarios adversariaux combinant `StrategyEngine` + `OrderReconciler` + `LiveRunner`.

---

## 6. Pistes d'amélioration de la stratégie & Matrice des constantes verrouillées

### 6.1 Correctifs stricts de conformité et de sûreté v2 (priorité immédiate, sans changer le modèle alpha)

1. **Rupture du deadlock `AUD-001` (`core/grid.rs`) :**  
   Ne plus bloquer indéfiniment `compute_skip_shift` lorsque tous les slots `Sell` (resp. `Buy`) sont `pending_rearm == true` ou lorsque `K_sell == 0` :
   - Soit borner la durée/distance du verrou `last_fill_price` (ou autoriser `compute_skip_shift` à suivre le marché au-delà d'un écart critique, par ex. lorsque le meilleur `Buy` se retrouve à $> 150\text{ bps}$ sous le mid alors qu'aucun `Sell` n'est éligible), soit découpler le suivi de centre `shift_ln` de la barrière `last_fill_price` (ou conserver au moins `1` slot ancre libre par côté dès qu'il existe du stock `free_base >= min_order_base`).
2. **Suppression de la perte silencieuse de fills (`AUD-002`, `reconciler/shadow.rs:484-496`) :**  
   Sur **tout** `CancelAccepted` (et non uniquement `CancelingForRepost`) issu de `DELETE`, si la réponse HTTP était `404` (ou systématiquement via `QueryOrder` + `QueryBalances` avant d'effacer le slot), interroger `GET /1.0/orders/{id}` et remonter `ConfirmedFill` si `filled_base_size >= original_base_size` (et actualiser les soldes s'il y a fill partiel).
3. **Validation strictement identitaire dans `OrderFound` (`AUD-003`, `reconciler/shadow.rs:504-527`) :**  
   Dans `OrderFound`, ne jamais appliquer le snapshot au slot `*slot` si `self.slots[k]` contient un autre `venue_order_id` ou un autre `client_order_id` que celui du snapshot ! Rechercher d'abord par `venue_order_id` puis `client_order_id`, et ignorer un `OrderFound` obsolète (tout en conservant l'émission de `ConfirmedFill` si `filled_base == original_base` et non encore comptabilisé).
4. **Récupération sur `RateLimited429` / `TransientReadError` pour `OrdersMutate` (`AUD-005`, `reconciler/shadow.rs`) :**  
   Introduire un état/retour explicite sur échec d'envoi `CancelOrder` / `PlaceLimit` / `ReplaceLimit` : en cas de `429` ou `Transient` sur `CancelOrder`, rétablir l'état antérieur (`RestingActive` ou re-planifier `CancelOrder` au tick suivant après backoff) au lieu de laisser `Canceling` / `CancelingForRepost` verrouillés à vie. Sur `429` sur `PlaceLimit`, remettre le slot à `Idle` immédiatement sans attendre `600 ms` de `PendingReconcile`.
5. **Cohérence de `strategy_allocatable_balances` et horodatage post-`await` (`AUD-006`, `AUD-011`) :**  
   Remplacer l'horodatage unique `now` par `TsMs::from_millis(wall_clock_ms())` après chaque `await` réseau dans `live/runner.rs`, et utiliser un suivi comptable exact (ou `QueryBalances` après chaque fill/cancel confirmé) sans jamais additionner `latest_balances.free_quote` (déjà net ou brut) à `bot_res.reserved_quote` de façon ambiguë.
6. **Hystérésis de prix et augmentation du délai d'indexation réel (`AUD-004`, `AUD-007`) :**  
   Ajouter une bande morte de remplacement sur `PUT` (par ex. `|\Delta p| / p >= 1 bp` ou `>= 2` ticks, et durée minimale de séjour `dwell >= 2 000 ms` hors risque de cross BBO), ainsi qu'un délai `PendingReconcile` plus réaliste (`>= 1 500–2 000 ms` post-réception avant d'autoriser la remise à `Idle`, éliminant les faux orphelins).

### 6.2 Améliorations structurelles de la stratégie pour v2.1 / v3

1. **Positionnement de grille résilient à la non-contiguïté (`AUD-008`, `Stratégie`) :**  
   Au lieu de $p_k^{\text{raw}} = M_t^{\text{eff}} \exp(u_k \mp g_t)$ qui croise virtuellement les slots dès que $k_b > k_s$, définir les prix cibles des slots `Buy` strictement sous $\min(B_t,\; P_t e^{-\frac{1}{2}\delta_t})$ et ceux des slots `Sell` strictement au-dessus de $\max(A_t,\; P_t e^{+\frac{1}{2}\delta_t})$ en indexant chaque côté par son rang ordinal actif côté `Buy` / côté `Sell`, garantissant qu'aucun `Buy` ne rentre dans le spread ni ne croise un `Sell`.
2. **Adaptation du pas de grille au spread réel / volatilité (`AUD-010`) :**  
   Un pas fixe `1 bp` (`0,01 %`) pour un spread `ETH-EUR` de `7,5 bps` et des ordres `min_quote_size = 0,10 EUR` sur `2 100 EUR` est trop serré : élargir le pas effectif $\Delta_{\text{eff}} = \max(\Delta,\; \alpha \cdot \delta_t)$ (ou répartir la grille sur `±250–400 bps` au lieu de `±100 bps`) réduit la sélection adverse en tendance et limite les retournements à perte.
3. **Skew d'inventaire continu et plancher dynamique sur `min_quote_size` (`AUD-009`, `AUD-010`) :**  
   Moduler le biais des prix ou le nombre de barreaux actifs par côté selon l'écart d'inventaire $(f_{\text{base}} - 0.5)$ afin de freiner l'accumulation dans une tendance baissière (et accélérer l'écoulement avant d'atteindre `K_sell = 0`), et vérifier systématiquement un plancher d'ordre $\ge 1,05 \cdot \text{min\_quote\_size}$ aux barreaux de tête pour éviter la fragilité de `BarNum(1)` près du seuil naturel.
4. **Simulateur réaliste (`src/sim/`) pour v2.1 :**  
   Intégrer `OrderReconciler` dans une boucle de simulation avec latence d'indexation (`200–1200 ms`), fills partiels aléatoires/carnet et jeux de données `ETH-EUR` multi-régimes (`market_data/`).

---

### 6.3 Matrice de vérification des 16 constantes verrouillées (`SPEC.md` §3 vs `src/config.rs`)

| Constante | Valeur `SPEC.md` | Valeur `src/config.rs` | Conformité code/spec | Évaluation critique en production (`ETH-EUR`) |
| :--- | :---: | :---: | :---: | :--- |
| `ACTIVE_ORDERS_PER_SIDE` | `2` | `2` (`config.rs:15` via `domain/types.rs:18`) | Conforme | Adapté (`<= 4` ordres totaux), mais `Cancel`+`Place` prend 2+ ticks à `1 cmd/tick`. |
| `MAX_STRATEGY_ACTIVE_ORDERS` | `4` | `4` (`config.rs:31`) | Conforme | Sûr tant que `orphan_cleanup` ne laisse pas d'orphelins non purgés. |
| `NB_BARS` | `200` | `200` (`config.rs:15` via `domain/types.rs:15`) | Conforme | Impose `c_0 > 20 100 * min_quote_size` (`2 010 EUR`), trop proche de `2 100 EUR`. |
| `GRID_STEP_LN` ($\Delta$) | `1e-4` (`1 bp`) | `1e-4` (`config.rs:34`) | Conforme | Trop fin vs spread `ETH-EUR` (`7,5 bps`) et tick `0,01 EUR` (`0,08 bps`). |
| `GRID_HALF_RANGE_LN` ($W$) | `1e-2` (`100 bps`) | `1e-2` (`config.rs:37`) | Conforme | Traversé en `< 30 min` lors de mouvements de `2–3 %` ; force l'épuisement d'un côté. |
| `TRIANGULAR_DENOM` ($T_{200}$) | `20_100` | `20_100` (`config.rs:15` via `domain/types.rs:21`) | Conforme | Exact mathématiquement, mais couple la taille du barreau 1 au seuil `20 100 * s_min`. |
| `EMA_HORIZON_SECS` | `86_400` (`24 h`) | `86_400` (`config.rs:40`) | Conforme | Quasi-statique à l'échelle d'une séance (`-13 bps` en `2 h` pour `-278 bps` spot). |
| `DEADBAND_WINDOW_SECS` | `60` (`60_000 ms`) | `60` (`config.rs:43,46`) | Conforme | Bruit haute fréquence sur `60 s` $\implies$ oscillation de $g_t$ $\implies$ `8 952` `PUT` (`AUD-004`). |
| `STARTUP_SHIFT_PENALTY_WEIGHT` | `0.20` | `0.20` (`config.rs:49`) | Conforme | Comportement conforme à `REQ-STR-007`. |
| `MAX_SKIP_SHIFT_STEPS_PER_TICK` | `10_000` | `10_000` (`config.rs:52`) | Conforme | Garde efficace contre les boucles infinies ; jamais atteint en live. |
| `VENUE_HARD_OPEN_ORDER_CAP` | `300` | `300` (`config.rs:55`) | Conforme | Exactement aligné avec Revolut X. |
| `MAX_TOTAL_ACTIVE_ORDERS` | `296` | `296` (`config.rs:58`) | Conforme | Garde de sécurité valide (peut être faussé si `active_orders(limit=300)` était paginé). |
| `CLIENT_PACING_RPS` | `9` | `9` (`config.rs:61`) | Conforme | Jamais saturé en live (`<= 5 req/s` observé) grâce au bridage à 1 mutation/tick. |
| `CLIENT_MIN_INTERVAL_MS` | `112` | `112` (`config.rs:64`) | Conforme | Non respecté uniquement dans le fallback de `shutdown_kill_switch` (`AUD-012`). |
| `DEFAULT_RETRY_AFTER_MS` | `250` | `250` (`config.rs:67`) | Conforme | Conforme à `docs/revx-client.md` §1 règle 7. |
| `VISIBILITY_GRACE_MS` | `600` | `600` (`config.rs:70`) | Conforme | **Sous-dimensionnée** en pratique sous latence REST (`AUD-007`, `AUD-011`). |
