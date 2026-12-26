#!/usr/bin/env python3
"""Client de démonstration pour les workflows d’approbation AgSDL."""

import argparse
from collections import Counter
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
import json
import subprocess
import sys
import time
import unicodedata


class ReplayBusy(RuntimeError):
    """Un autre client utilise le créneau de vérification de l’hôte."""


class PageChanged(RuntimeError):
    """L’hôte a invalidé la suite d’une liste en cours de lecture."""


def terminal_text(text):
    """Les textes des agents restent des données, même dans un terminal."""
    return "".join(
        json.dumps(c, ensure_ascii=True)[1:-1]
        if c != "\n" and unicodedata.category(c).startswith("C") else c
        for c in text
    )


def display(value, indent=None):
    return terminal_text(json.dumps(value, ensure_ascii=False, indent=indent))


def display_message(source):
    # L’encodeur standard ne conserve ni les décimales arbitraires ni -0.
    # Dès qu’un nombre apparaît, garder le JSON exact reçu de l’hôte.
    has_number = False

    def number(token):
        nonlocal has_number
        has_number = True
        return token

    message = json.loads(source, parse_int=number, parse_float=number)
    return terminal_text(source) if has_number else display(message, indent=2)


def brief(text):
    return text if len(text) <= 240 else text[:239] + "…"


def preparation_error(error):
    """Un refus peut contenir tout le registre et le plan compilé."""
    message = error.get("message", "")
    diagnostic = error
    if message.lstrip().startswith("{"):
        try:
            report = json.loads(message, parse_int=str)
        except ValueError:
            report = {}
        findings = (
            item for section in ("static", "runtime")
            for item in report.get(section, {}).get("diagnostics", [])
            if item.get("severity", "error") == "error"
        )
        diagnostic = next(findings, {})
        message = diagnostic.get("message", "Consultez le rapport de preflight.")
    else:
        # Pour les projets, le diagnostic localisé précède le rapport.
        message = message.partition(". Compile report: ")[0]

    location = diagnostic.get("pointer") or diagnostic.get("path") or error.get("pointer") or ""
    return "Préparation refusée. " + display({
        "code": brief(diagnostic.get("code", error["code"])),
        "pointer": brief(location),
        "message": brief(message),
    })


@contextmanager
def connection(args):
    command = [args.host, "--connect", "--data", args.data]
    with subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE) as proxy:
        def read():
            line = proxy.stdout.readline()
            if not line:
                raise RuntimeError("Connexion perdue. Reprenez avec le même identifiant.")
            return json.loads(line)

        def call(op, **fields):
            command = json.dumps({"op": op, **fields}, allow_nan=False)
            proxy.stdin.write(command.encode() + b"\n")
            proxy.stdin.flush()
            reply = read()
            if "result" not in reply:
                error = reply.get("error", {})
                if op in ("preflight", "start") and error.get("code") == "UNSUPPORTED":
                    raise RuntimeError(preparation_error(error))
                if op == "verify" and error.get("code") == "REPLAY_BUSY":
                    raise ReplayBusy(display(reply))
                if (op in ("inspect", "humans") and "continuation" in fields
                        and error.get("code") == "CONFLICT"
                        and error.get("pointer") == "continuation"):
                    raise PageChanged(display(reply))
                raise RuntimeError(display(reply))
            return reply["result"]

        try:
            if read().get("ready") is not True:
                raise RuntimeError("L’hôte est indisponible.")
            yield call
        finally:
            # Un client peut se détacher même au milieu de subscribe.
            if proxy.poll() is None:
                proxy.terminate()


def locate(call, args):
    # Une reprise ne doit jamais provoquer un nouveau Start par inadvertance.
    page = {}
    while True:
        result = call("runs", page=page)
        for run in result["runs"]:
            if run["requestId"] == args.request:
                return run
        if result["nextPage"] is None:
            break
        page = {"afterRequestId": result["nextPage"]}
    if args.action != "start":
        raise RuntimeError("Exécution introuvable. Vérifiez le répertoire et l’identifiant.")
    if call("capacity").get("shutdownStarted"):
        raise RuntimeError("Cet hôte en cours d’arrêt accepte uniquement la consultation.")
    entry = {"deliveryId": args.request, "messageJson": "{}"}
    report = call("preflight", entry=entry)
    if not (report["static"]["valid"] and report["runtime"]["supported"]
            and report["entryValidation"]["shapeValid"]):
        raise RuntimeError("Préparation refusée. Consultez le rapport de preflight.")
    return call("start", requestId=args.request, entry=entry)


def deadline(milliseconds):
    try:
        instant = datetime(1970, 1, 1, tzinfo=timezone.utc) + timedelta(milliseconds=milliseconds)
    except OverflowError:
        return f"{milliseconds} ms depuis l’époque Unix"
    return instant.strftime("%Y-%m-%d %H:%M:%S") + f".{milliseconds % 1000:03d} UTC"


def show_expiry(flow):
    clock = flow.get("clock") or {}
    if clock.get("kind") == "available":
        value = clock["value"]
        if value.get("timeoutMs") is not None:
            # AgSDL conserve l’écriture exacte du nombre, par exemple 60e3.
            # Borner avant int() pour ne jamais développer un exposant géant.
            expiry = "hors plage d’affichage"
            try:
                delay = Decimal(value["timeoutMs"])
                if (delay.is_finite() and 0 <= delay < 2**64
                        and delay == delay.to_integral_value()):
                    expiry = deadline(int(value["openedAtMs"]) + int(delay))
            except InvalidOperation:
                pass
            print("Échéance de la décision", expiry, flush=True)


def decision(request):
    flow = json.loads(request["flowJson"])
    content = flow["content"]
    print(display(content["title"]))
    show_expiry(flow)
    if content.get("description"):
        print(display(content["description"]))
    if content.get("messageJson"):
        print(display_message(content["messageJson"]))
    choices = content["choices"]
    print("Choix disponibles", display(choices))
    choice = input("Votre choix (Entrée pour quitter) > ")
    if not choice:
        raise EOFError
    if choice not in choices:
        raise RuntimeError("Choix inconnu. Aucune réponse envoyée.")
    comment = input("Commentaire > ")
    return {"kind": "approval", "choice": choice, "comment": comment}


def needs_refresh(page):
    return "snapshot" in page or any(
        change["kind"] not in ("work", "usage", "diagnostic") for change in page["changes"]
    )


def read_changes(call, query, after, *, follow):
    """Lire jusqu’à une modification des vues ou la fin du rattrapage."""
    while True:
        page = call("subscribe" if follow else "changes", query=query, after=after)
        if needs_refresh(page) or (not follow and not page["hasMore"]):
            return page
        after = page["cursor"]


def complete_pages(call, first, op, key, **scope):
    while first["nextPage"] is not None:
        page = call(op, continuation=first["nextPage"], **scope)
        first[key].extend(page[key])
        first["nextPage"] = page["nextPage"]


def read_snapshot(call, query, page=None):
    delay = 0.02
    while True:
        if page is None or "snapshot" not in page:
            page = call("changes", query=query)
        view = page["snapshot"]["projection"]
        humans = page["snapshot"]["humans"]
        if view["nextPage"] is None and humans["nextPage"] is None:
            return page
        try:
            complete_pages(call, view, "inspect", "items", query=query)
            complete_pages(call, humans, "humans", "requests", scope=humans["scope"])
        except PageChanged:
            # Ne jamais conserver une liste si l’autre est devenue périmée.
            page = None
        else:
            # Une décision a pu changer après la lecture de sa dernière page.
            check = read_changes(call, query, page["cursor"], follow=False)
            if not needs_refresh(check):
                page["cursor"] = check["cursor"]
                return page
            page = check
            if "snapshot" in page:
                continue
        time.sleep(delay)
        delay = min(delay * 2, 0.25)


def decision_outcome(state):
    if state["kind"] == "expired":
        return "échéance dépassée"
    if state["kind"] == "cancelled":
        return "décision annulée"
    resolution = state.get("resolution") or {}
    answer = (resolution.get("answer") or {}).get("answer") or {}
    if resolution.get("accepted") and "choice" in answer:
        return display(answer["choice"])
    return "sans décision"


def finish(call, query, page):
    # Plusieurs observateurs peuvent atteindre le verdict au même instant.
    # Réessayer uniquement la lecture, jamais le dépôt d’une décision.
    delays = iter((0.05, 0.1, 0.2, 0.4, 0.8))
    pending = 3
    while True:
        try:
            status = call("verify", query=query)["status"]
        except ReplayBusy:
            delay = next(delays, None)
            if delay is None:
                status = "indisponible (autre rejeu en cours)"
                break
            time.sleep(delay)
            continue
        # La dernière transition peut précéder l’acquittement de la décision.
        if status != "unsettled" or not pending:
            break
        pending -= 1
        page = call("subscribe", query=query, after=page["cursor"], waitMs=500)
    page = read_snapshot(call, query)
    view = page["snapshot"]["projection"]
    attested = view.get("stopResolution") is not None
    if attested:
        print("Arrêt attesté par un opérateur, sans verdict AgSDL.")
    else:
        print("Verdict du workflow", display(view["verdict"]))
    for request in page["snapshot"]["humans"]["requests"]:
        if request["status"] == "unavailable":
            print("Décision indisponible, le journal est incohérent.")
            continue
        flow = json.loads(request.get("flowJson") or "{}")
        if flow.get("content", {}).get("kind") == "flowChoice":
            print(display(flow["content"]["title"]), "→", decision_outcome(flow["state"]))
    print("Rejeu du journal (hors attestation)" if attested else "Rejeu", display(status))
    totals = call("usage", query=query)["totals"]
    metrics = totals.pop("metrics")
    print("Activité", display(totals))
    for name in ("inputTokens", "outputTokens", "costNanoUsd"):
        print(name, display(metrics[name]))


def active_steps(call, query, view):
    """La phase running peut précéder l’admission ou masquer une suspension."""
    active = []
    others = Counter()
    holds = view.get("operatorWorks", {})
    admitted = None
    for item in view["items"]:
        if item["kind"] != "activation" or item["value"]["phase"] == "done":
            continue
        work = item["value"]
        phase = work["phase"]
        hold = holds.get(work.get("id"), {}).get("kind")
        if hold == "holding":
            phase = "suspension en cours"
        elif hold == "held":
            phase = "suspendu"
            if not view.get("paused") and not view["stopping"]:
                phase += ", reprise par resumeWork"
        elif phase == "running" and work.get("agent") and work.get("physical"):
            # Une seule page inclut les admissions même sans mesure de jetons.
            # Une page tronquée ou plus récente ne prouve pas une absence.
            if admitted is None:
                report = call("usage", query=query)
                current = report["revision"] == view["revision"]
                rows = report["activations"] if current else []
                admitted = {row["activationId"] for row in rows}
                complete = current and not report["detailsTruncated"]
            if work["id"] in admitted:
                phase = "admis"
            else:
                phase = "en attente d’admission" if complete else "admission non vérifiée"
        if len(active) >= 12:
            others[phase] += 1
            continue
        label = brief("/".join(work["step"] or []) or work.get("agent") or "entrée")
        if "waitDeadlineMs" in work:
            label += " → " + deadline(int(work["waitDeadlineMs"]))
        active.append(label + " (" + phase + ")")
    active.extend(f"+{count} ({phase})" for phase, count in sorted(others.items()))
    return active


def observe(call, query, interactive, seen):
    page = None
    previous = None
    was_paused = False
    warned = set()
    while True:
        page = read_snapshot(call, query, page)
        snapshot = page["snapshot"]
        view, humans = snapshot["projection"], snapshot["humans"]
        for flag, message in (
            ("stopRecoveryQuarantined", "Récupération de l’arrêt en quarantaine."),
            ("terminationUncertain", "Fin physique du travail non confirmée par l’hôte."),
        ):
            if view.get(flag) and flag not in warned:
                print(message, flush=True)
                warned.add(flag)
        if view["verdict"] is not None or view.get("stopResolution") is not None:
            finish(call, query, page)
            return None
        paused = bool(view.get("paused"))
        if paused != was_paused:
            if paused:
                print("Exécution en pause. Les décisions restent ouvertes jusqu’à leur échéance. "
                      "La suite attend la commande resumeRun.", flush=True)
            else:
                print("Exécution reprise.", flush=True)
            was_paused = paused
        active = active_steps(call, query, view)
        if active != previous:
            print("Étapes actives", display(active), flush=True)
            previous = active
        for request in humans["requests"]:
            if request["status"] != "open" or request["id"] in seen:
                continue
            flow = json.loads(request.get("flowJson") or "{}")
            content = flow.get("content", {})
            if content.get("kind") != "flowChoice":
                raise RuntimeError("Une demande requiert le client complet de l’opérateur.")
            if not content.get("choices"):
                raise RuntimeError("Le contenu de la décision ne peut pas être vérifié.")
            if interactive and not view["stopping"]:
                return request
            print("Décision en attente", display(content["title"]), flush=True)
            show_expiry(flow)
            if not interactive:
                seen.add(request["id"])
        page = read_changes(call, query, page["cursor"], follow=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["start", "watch", "review"])
    parser.add_argument("request", help="identifiant stable de la demande de démarrage")
    parser.add_argument("--data", required=True, help="répertoire du serveur local")
    parser.add_argument("--host", default="argentic-host", help="chemin du binaire")
    args = parser.parse_args()
    with connection(args) as call:
        run = locate(call, args)
    identity = run["receipt"]["identity"]
    scope = {"source": run["source"], "systemStartId": identity["systemStartId"]}
    query = {**scope, "snapshotId": identity["snapshotId"]}
    print("Exécution", display(query), flush=True)
    if args.action == "start":
        return
    seen = set()
    while True:
        with connection(args) as call:
            request = observe(call, query, args.action == "review", seen)
        if request is None:
            return
        # Ne réserver aucune connexion pendant la réflexion de la personne.
        answer = decision(request)
        with connection(args) as call:
            receipt = call("answer", input={
                "scope": scope, "requestId": request["id"],
                "expectedRevision": request["revision"],
                "answerId": "review-" + request["id"], "answer": answer,
            })
        print("Réponse déposée", display(receipt))
        seen.add(request["id"])


if __name__ == "__main__":
    try:
        main()
    except (KeyboardInterrupt, EOFError):
        print("\nClient détaché.", file=sys.stderr)
    except (RuntimeError, OSError, ValueError, KeyError) as error:
        sys.exit(str(error))
