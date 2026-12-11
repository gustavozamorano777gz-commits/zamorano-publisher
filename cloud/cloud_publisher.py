"""Publicador em nuvem (GitHub Actions) — publica com o PC DESLIGADO.

Fluxo híbrido (detalhes em docs/INFRAESTRUTURA_NUVEM.md):
  1. No PC: você aprova os vídeos; `zca.py cloud-sync` envia os MP4 dos próximos dias ao bucket PÚBLICO
     (só vídeos) e grava queue.json no bucket PRIVADO. Também lê state.json (o que a nuvem já publicou).
  2. Na nuvem: este script roda no cron do GitHub Actions perto de cada horário, publica o que estiver
     vencido (tolerância padrão de 3 h), apaga o vídeo do bucket público e grava state.json no bucket privado.

Proteções:
  * nunca publica o mesmo uid duas vezes (state.published) e reserva o post ANTES de criar o container
    (state.claims) — uma execução atrasada/simultânea reaproveita o container em vez de criar outro;
  * container já PUBLISHED (queda entre publicar e gravar) é reconhecido e não é republicado;
  * no máximo 1 publicação por execução e intervalo mínimo entre publicações;
  * horário perdido além da tolerância NÃO é publicado (fica para o PC remarcar);
  * token inválido (código 190) interrompe tudo e registra auth_error (o painel mostra o alerta);
  * pausa: variável PAUSED=1 no GitHub OU pausa feita no painel local (queue.json "paused": true);
  * login unificado (padrão): token de usuário do sistema configurado sem expiração, host graph.facebook.com;
    login do Instagram (apps antigos, IG_AUTH_MODE=instagram_login): token renovado aqui (refresh_access_token)
    e guardado no bucket privado.

Secrets (GitHub > Settings > Secrets and variables > Actions):
  IG_ACCESS_TOKEN, IG_USER_ID, SUPABASE_URL, SUPABASE_SERVICE_KEY
Variáveis opcionais: SUPABASE_BUCKET (padrão reels), SUPABASE_PRIVATE_BUCKET (padrão zca-private),
  GRAPH_VERSION, MAX_LATE_MINUTES (180), MIN_GAP_MINUTES (120), PAUSED.
Só usa a biblioteca `requests`.
"""
from __future__ import annotations

import json
import os
import sys
import time
from datetime import datetime, timedelta, timezone

import requests

VER = os.environ.get("GRAPH_VERSION") or "v27.0"
# IG_AUTH_MODE=unified (padrão; token de usuário do sistema, sem expiração, host graph.facebook.com)
# ou instagram_login (token de 60 dias renovável, host graph.instagram.com)
AUTH_MODE = (os.environ.get("IG_AUTH_MODE") or "unified").strip().lower()
BASE = f"https://{'graph.facebook.com' if AUTH_MODE != 'instagram_login' else 'graph.instagram.com'}/{VER}"
SB = os.environ.get("SUPABASE_URL", "").rstrip("/")
KEY = os.environ.get("SUPABASE_SERVICE_KEY", "")
PUBLIC_BUCKET = os.environ.get("SUPABASE_BUCKET") or "reels"
PRIVATE_BUCKET = os.environ.get("SUPABASE_PRIVATE_BUCKET") or "zca-private"
IG = os.environ.get("IG_USER_ID", "")
MAX_LATE = timedelta(minutes=int(os.environ.get("MAX_LATE_MINUTES") or 180))
MIN_GAP = timedelta(minutes=int(os.environ.get("MIN_GAP_MINUTES") or 120))
MAX_PER_RUN = 1
POLL_S, POLL_MAX = 30, 10            # Meta: consultar ~1x/min por no máx. 5 min
AUTH_CODES = {190, 102, 463, 467}


class IGError(Exception):
    def __init__(self, msg, code=None, auth=False):
        super().__init__(msg)
        self.code, self.auth = code, auth


# ---------------- Supabase Storage ----------------
def _h(extra=None):
    return {"Authorization": f"Bearer {KEY}", "apikey": KEY, **(extra or {})}


def sb_get(name: str, http=requests):
    r = http.get(f"{SB}/storage/v1/object/{PRIVATE_BUCKET}/{name}", headers=_h(), timeout=30)
    if r.status_code == 200:
        return r.json()
    if r.status_code in (400, 404):
        return None
    raise RuntimeError(f"Supabase GET {name}: HTTP {r.status_code}")


def sb_put(name: str, data: dict, http=requests):
    r = http.post(f"{SB}/storage/v1/object/{PRIVATE_BUCKET}/{name}", data=json.dumps(data, ensure_ascii=False).encode(),
                  headers=_h({"Content-Type": "application/json", "x-upsert": "true"}), timeout=30)
    if r.status_code >= 300:
        raise RuntimeError(f"Supabase PUT {name}: HTTP {r.status_code}")


def sb_keepalive(http=requests) -> bool:
    """Consulta leve à API do banco (PostgREST). O plano Free pausa projetos após 1 semana de inatividade
    (supabase.com/pricing) sem definir o que conta como atividade; esta chamada a cada execução reduz o risco."""
    try:
        return http.get(f"{SB}/rest/v1/", headers=_h(), timeout=20).status_code == 200
    except Exception:
        return False


def sb_delete_video(name: str, http=requests):
    try:
        http.delete(f"{SB}/storage/v1/object/{PUBLIC_BUCKET}", json={"prefixes": [name]}, headers=_h(), timeout=30)
    except requests.RequestException as e:
        print(f"aviso: não apagou {name}: {e}")


# ---------------- Instagram ----------------
def ig(method: str, path: str, token: str, http=requests, **params):
    fn = http.post if method == "POST" else http.get
    kw = {"data" if method == "POST" else "params": {**params, "access_token": token}}
    r = fn(f"{BASE}/{path}" if not path.startswith("http") else path, timeout=120, **kw)
    try:
        d = r.json()
    except ValueError:
        d = {"raw": r.text[:200]}
    if r.status_code >= 400 or "error" in d:
        err = d.get("error", {}) if isinstance(d, dict) else {}
        code = err.get("code")
        raise IGError(f"HTTP {r.status_code} code={code}: {err.get('message', d)}"[:300], code, code in AUTH_CODES)
    return d


def current_token(state: dict, http=requests) -> str:
    """Usa o token mais novo (secret do GitHub ou o renovado e guardado no bucket privado) e renova se preciso."""
    tok = sb_get("token.json", http) or {}
    token = tok.get("access_token") or os.environ.get("IG_ACCESS_TOKEN", "")
    issued = tok.get("issued_at", 0)
    expires = tok.get("expires_at", 0)
    now = time.time()
    if AUTH_MODE != "instagram_login":
        return token          # login unificado: token de usuário do sistema não usa refresh_access_token
    # renova se tem >= 24 h de idade e (vence em < 30 dias ou validade desconhecida)
    if token and (now - issued > 86400) and (not expires or expires - now < 30 * 86400):
        try:
            r = http.get("https://graph.instagram.com/refresh_access_token",
                         params={"grant_type": "ig_refresh_token", "access_token": token}, timeout=30)
            d = r.json()
            if r.status_code == 200 and d.get("access_token"):
                token = d["access_token"]
                sb_put("token.json", {"access_token": token, "issued_at": now,
                                      "expires_at": now + int(d.get("expires_in", 5183944))}, http)
                state["token_refreshed_at"] = datetime.now(timezone.utc).isoformat(timespec="seconds")
            else:
                state["token_warning"] = f"renovação recusada: HTTP {r.status_code}"
        except Exception as e:
            state["token_warning"] = f"renovação falhou: {str(e)[:120]}"
    return token


def run(http=requests, now: datetime | None = None, sleep=time.sleep) -> dict:
    now = now or datetime.now(timezone.utc)
    report = {"at": now.isoformat(timespec="seconds"), "published": [], "skipped": []}
    if os.environ.get("PAUSED") == "1":
        report["skipped"].append("PAUSADO (variável PAUSED=1)")
        return report
    if not all([SB, KEY, IG]):
        raise SystemExit("Faltam secrets (IG_USER_ID, SUPABASE_URL, SUPABASE_SERVICE_KEY)")
    report["supabase_keepalive"] = sb_keepalive(http)
    queue = sb_get("queue.json", http) or {"items": []}
    state = sb_get("state.json", http) or {}
    for k in ("published", "errors", "claims"):
        state.setdefault(k, {})
    state["heartbeat"] = report["at"]
    if queue.get("paused"):
        report["skipped"].append("PAUSADO pelo painel local")
        sb_put("state.json", state, http)
        return report
    if state.get("auth_error"):
        report["skipped"].append("token inválido — reconecte no PC e atualize o secret IG_ACCESS_TOKEN")
        sb_put("state.json", state, http)
        return report
    token = current_token(state, http)
    # conferência só de leitura do token (não publica nada): token revogado é detectado mesmo com a fila vazia
    try:
        state["account"] = ig("GET", IG, token, http, fields="username").get("username")
        state.pop("token_check_error", None)
    except IGError as e:
        if e.auth:
            state["auth_error"] = str(e)
            sb_put("state.json", state, http)
            report["skipped"].append("token inválido")
            return report
        state["token_check_error"] = str(e)[:200]
    except requests.RequestException as e:
        state["token_check_error"] = f"rede: {str(e)[:150]}"
    # intervalo mínimo também em relação ao que o PC publicou (queue.json "last_published_at", gravado pelo PC)
    times = [datetime.fromisoformat(v["at"]) for v in state["published"].values()]
    if queue.get("last_published_at"):
        times.append(datetime.fromisoformat(queue["last_published_at"]))
    last = max(times or [now - timedelta(days=1)])
    done = 0
    for it in sorted(queue.get("items", []), key=lambda x: x["publish_at"]):
        uid = it["uid"]
        if uid in state["published"] or state["errors"].get(uid, {}).get("final"):
            continue
        due = datetime.fromisoformat(it["publish_at"])
        if due > now:
            continue
        if now - due > MAX_LATE:
            report["skipped"].append(f"{uid}: horário perdido (> {MAX_LATE}); o PC remarca")
            continue
        if done >= MAX_PER_RUN or now - last < MIN_GAP:
            report["skipped"].append(f"{uid}: aguardando intervalo mínimo")
            break
        claim = state["claims"].get(uid, {})
        try:
            cid = claim.get("container_id")
            if cid:
                st = ig("GET", cid, token, http, fields="status_code").get("status_code")
                if st == "PUBLISHED":
                    state["published"][uid] = {"media_id": claim.get("media_id"), "at": now.isoformat(timespec="seconds"),
                                               "note": "recuperado: container já publicado"}
                    sb_delete_video(it.get("file", ""), http)
                    sb_put("state.json", state, http)
                    continue
                if st in ("ERROR", "EXPIRED"):
                    cid = None
            if not cid:
                # reserva antes de criar: execução paralela/atrasada não cria segundo container
                state["claims"][uid] = {"at": now.isoformat(timespec="seconds"), "run": os.environ.get("GITHUB_RUN_ID", "local")}
                sb_put("state.json", state, http)
                cid = ig("POST", f"{IG}/media", token, http, media_type="REELS", video_url=it["video_url"],
                         caption=it["caption"], share_to_feed="true", thumb_offset=str(it.get("thumb_offset_ms", 2500)))["id"]
                state["claims"][uid]["container_id"] = cid
                sb_put("state.json", state, http)
            status = "IN_PROGRESS"
            for _ in range(POLL_MAX):
                status = ig("GET", cid, token, http, fields="status_code").get("status_code")
                if status in ("FINISHED", "ERROR", "EXPIRED", "PUBLISHED"):
                    break
                sleep(POLL_S)
            if status != "FINISHED":
                raise IGError(f"container {status}")
            if os.environ.get("PAUSED") == "1" or (sb_get("queue.json", http) or {}).get("paused"):
                report["skipped"].append(f"{uid}: pausa acionada antes do envio final")
                break
            mid = ig("POST", f"{IG}/media_publish", token, http, creation_id=cid)["id"]
            state["published"][uid] = {"media_id": mid, "at": now.isoformat(timespec="seconds")}
            state["claims"].pop(uid, None)
            sb_put("state.json", state, http)
            sb_delete_video(it.get("file", ""), http)       # libera espaço do plano gratuito
            report["published"].append(uid)
            done += 1
            last = now
        except IGError as e:
            if e.auth:
                state["auth_error"] = str(e)
                sb_put("state.json", state, http)
                report["skipped"].append("token inválido")
                break
            err = state["errors"].setdefault(uid, {"attempts": 0})
            err["attempts"] += 1
            err["last"] = str(e)[:300]
            err["final"] = err["attempts"] >= 3
            report["skipped"].append(f"{uid}: erro {e}")
            sb_put("state.json", state, http)
        except requests.RequestException as e:          # rede: tenta na próxima execução, sem gastar tentativa
            report["skipped"].append(f"{uid}: rede {e}")
            break
    sb_put("state.json", state, http)
    return report


if __name__ == "__main__":
    out = run()
    print(json.dumps(out, ensure_ascii=False, indent=2))
    sys.exit(0)
