#!/usr/bin/env python3
"""Client de démonstration pour les petits workflows d’approbation AgSDL."""

import argparse
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
import json
import subprocess
import sys
import time
import unicodedata


class ReplayBusy(RuntimeError):
    """Un autre client utilise le créneau de vérification de l’hôte."""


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
                if op == "verify" and reply.get("error", {}).get("code") == "REPLAY_BUSY":
                    raise ReplayBusy(display(reply))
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
            end = int(value["openedAtMs"]) + int(value["timeoutMs"])
            print("Échéance de la décision", deadline(end), flush=True)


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
    page = call("changes", query=query)
    print("Verdict du workflow", display(page["snapshot"]["projection"]["verdict"]))
    for request in page["snapshot"]["humans"]["requests"]:
        flow = json.loads(request["flowJson"] or "{}")
        if flow.get("content", {}).get("kind") == "flowChoice":
            resolution = flow["state"].get("resolution") or {}
            answer = (resolution.get("answer") or {}).get("answer") or {}
            choice = answer.get("choice") if resolution.get("accepted") else None
            print(display(flow["content"]["title"]), "→", display(choice))
    print("Rejeu", display(status))
    totals = call("usage", query=query)["totals"]
    metrics = totals.pop("metrics")
    print("Activité", display(totals))
    for name in ("inputTokens", "outputTokens", "costNanoUsd"):
        print(name, display(metrics[name]))


def observe(call, query, interactive, seen):
    page = call("changes", query=query)
    previous = None
    was_paused = False
    while True:
        snapshot = page["snapshot"]
        view, humans = snapshot["projection"], snapshot["humans"]
        if view["nextPage"] is not None or humans["nextPage"] is not None:
            raise RuntimeError("Cet exemple est limité aux exécutions d’une seule page.")
        if view["verdict"] is not None:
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
        active = []
        for item in view["items"]:
            if item["kind"] == "activation":
                work = item["value"]
                if work["phase"] != "done":
                    label = "/".join(work["step"] or []) or work["agent"] or "entrée"
                    if "waitDeadlineMs" in work:
                        label += " → " + deadline(int(work["waitDeadlineMs"]))
                    active.append(label + " (" + work["phase"] + ")")
        if active != previous:
            print("Étapes actives", display(active), flush=True)
            previous = active
        for request in humans["requests"]:
            if request["status"] != "open" or request["id"] in seen:
                continue
            flow = json.loads(request["flowJson"] or "{}")
            content = flow.get("content", {})
            if content.get("kind") != "flowChoice":
                raise RuntimeError("Une demande requiert le client complet de l’opérateur.")
            if interactive and not view["stopping"]:
                return request
            print("Décision en attente", display(content["title"]), flush=True)
            show_expiry(flow)
            if not interactive:
                seen.add(request["id"])
        while True:
            page = call("subscribe", query=query, after=page["cursor"])
            if "snapshot" in page:
                break
            if any(c["kind"] not in ("work", "usage", "diagnostic") for c in page["changes"]):
                # Une lecture atomique remplace les deux vues et le curseur.
                page = call("changes", query=query)
                break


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
