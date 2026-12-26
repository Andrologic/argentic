#!/usr/bin/env python3
"""Consultation, décisions et commandes explicites pour un hôte AgSDL local."""

import argparse
from collections import Counter
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from decimal import MAX_EMAX, Decimal, InvalidOperation, localcontext
import json
import re
import subprocess
import sys
import time
import unicodedata

MAX_LINE_BYTES = 8 * 1024 * 1024
MAX_MESSAGE_BYTES = 1_000_000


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


def inventory_pages(call):
    """Le curseur peut désigner une ligne écartée, même sur une page vide."""
    page = {}
    while True:
        result = call("runs", page=page)
        after = result["nextPage"]
        if after is not None and (
            not isinstance(after, str) or ("afterRequestId" in page and after <= page["afterRequestId"])
        ):
            raise RuntimeError("Le curseur de l’inventaire n’avance plus.")
        yield result
        if after is None:
            return
        page = {"afterRequestId": after}


def lookup_from_inventory(call, request):
    """Un serveur en cours de travail peut précéder la commande lookupRun."""
    incomplete = False
    for result in inventory_pages(call):
        incomplete = incomplete or bool(result.get("unavailableRuns"))
        matches = [run for run in result["runs"] if run["requestId"] == request]
        if matches:
            return {"runs": matches, "nextPage": None}
    if incomplete:
        raise RuntimeError("Inventaire incomplet. Impossible de confirmer l’absence de ce démarrage.")
    return {"runs": [], "nextPage": None}


def show_runs(call):
    visible = unavailable = 0
    for page in inventory_pages(call):
        visible += len(page["runs"])
        unavailable += page.get("unavailableRuns", 0)
        for run in page["runs"]:
            identity = run["receipt"]["identity"]
            fields = ["Démarrage " + display(run["requestId"]),
                      "systemStartId " + display(identity["systemStartId"])]
            if run.get("interrupted"):
                fields.append("interruption enregistrée")
            if run.get("stopRecoveryQuarantined"):
                fields.append("arrêt en quarantaine")
            print(" · ".join(fields))
    if unavailable:
        print("Enregistrements indisponibles", unavailable)
    elif not visible:
        print("Aucun démarrage enregistré.")


def show_capacity(call):
    def slots(value, prefix=""):
        return "sans plafond" if value is None else prefix + display(value)

    def occupancy(row):
        parts = [f"réservées {display(row['active'])}", f"dont incertaines {display(row['uncertain'])}",
                 f"en attente {display(row['waiting'])}", slots(row["limit"], "plafond ")]
        if row.get("cooldownRemainingMs") is not None:
            parts.append(f"délai restant {display(row['cooldownRemainingMs'])} ms")
        return " · ".join(parts)

    report = call("capacity")
    if report.get("shutdownStarted"):
        print("Arrêt engagé. L’hôte refuse tout nouveau démarrage.")
    print("Places de démarrage", slots(report["availableStartSlots"]),
          "· places d’exécution", slots(report["availableRunSlots"]),
          "· travaux par exécution", slots(report["maxActiveWorkPerRun"], "au plus "))
    agents = report["agents"]
    print("Places d’agents")
    print("Global ·", occupancy(agents["global"]))
    for key, label in (("harnesses", "Harnais"), ("groups", "Groupe"), ("runs", "Exécution")):
        for name, row in agents[key].items():
            print(label, display(name), "·", occupancy(row))
    print("Instantané local. Aucune place garantie.")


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
            command = json.dumps({"op": op, **fields}, ensure_ascii=False, allow_nan=False).encode() + b"\n"
            if len(command) > MAX_LINE_BYTES:
                raise RuntimeError("La commande dépasse la limite de 8 Mio de l’hôte.")
            proxy.stdin.write(command)
            proxy.stdin.flush()
            reply = read()
            if "result" not in reply:
                error = reply.get("error", {})
                if op == "lookupRun" and error.get("code") == "INVALID_COMMAND":
                    return lookup_from_inventory(call, fields["requestId"])
                if (op in ("inspect", "humans", "inbox") and "continuation" in fields
                        and error.get("code") == "CONFLICT"
                        and error.get("pointer") == "continuation"):
                    raise PageChanged("La liste a changé pendant sa lecture.")
                if op in ("runs", "capacity", "inbox"):
                    code = error.get("code", "consultation interrompue")
                    raise RuntimeError(f"Lecture de {op} impossible ({display(code)}).")
                if op == "lookupDelivery":
                    code = error.get("code", "consultation interrompue")
                    raise RuntimeError(f"Lecture de la remise impossible ({display(code)}). Aucun message envoyé.")
                if op in ("preflight", "start") and error.get("code") == "UNSUPPORTED":
                    raise RuntimeError(preparation_error(error))
                if op == "verify" and error.get("code") == "REPLAY_BUSY":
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


def read_message(path, limit):
    # L’hôte valide le JSON. Conserver même les fins de ligne et l’écriture exacte des nombres.
    with open(path, "rb") as stream:
        data = stream.read(limit + 1)
    if len(data) > limit:
        raise RuntimeError(f"Le message dépasse la limite de {limit} octets de l’hôte.")
    return data.decode("utf-8")


def locate(call, args):
    # Une reprise ne doit jamais provoquer un nouveau Start par inadvertance.
    result = call("lookupRun", requestId=args.request)
    runs = result["runs"]
    if (result.get("unavailableRuns") or result.get("nextPage") is not None or len(runs) > 1
            or (runs and runs[0]["requestId"] != args.request)):
        raise RuntimeError("La recherche ne correspond pas à cette demande de démarrage.")
    if runs and args.entry_file is None and not args.no_entry:
        return runs[0]
    if args.action != "start":
        raise RuntimeError("Exécution introuvable. Vérifiez le répertoire et l’identifiant.")
    if call("capacity").get("shutdownStarted"):
        raise RuntimeError("Cet hôte en cours d’arrêt accepte uniquement la consultation. Utilisez status.")
    entry = None
    if not args.no_entry:
        message = "{}" if args.entry_file is None else read_message(args.entry_file, MAX_LINE_BYTES)
        entry = {"deliveryId": args.request, "messageJson": message}
    if runs:
        # Seul l’hôte conserve le message d’origine et peut
        # vérifier que cette nouvelle soumission est identique.
        return call("start", requestId=args.request, entry=entry)
    report = call("preflight", entry=entry)
    if args.no_entry and (report.get("plan") or {}).get("entry") is not None:
        raise RuntimeError("Ce workflow exige un message d’entrée. Utilisez start sans --no-entry.")
    entry_check = report.get("entryValidation")
    if not (report["static"]["valid"] and report["runtime"]["supported"]
            and (entry_check["shapeValid"] if entry_check is not None else args.no_entry)):
        raise RuntimeError("Préparation refusée. Consultez le rapport de preflight.")
    return call("start", requestId=args.request, entry=entry)


def deadline(milliseconds):
    try:
        instant = datetime(1970, 1, 1, tzinfo=timezone.utc) + timedelta(milliseconds=milliseconds)
    except OverflowError:
        return f"{milliseconds} ms depuis l’époque Unix"
    return instant.strftime("%Y-%m-%d %H:%M:%S") + f".{milliseconds % 1000:03d} UTC"


def decision_expiry(value):
    """Clé de tri exacte et échéance lisible, sans développer les grands exposants."""
    if value.get("timeoutMs") is None:
        return (2,), "sans échéance"
    raw = str(value["timeoutMs"])
    opened = int(value["openedAtMs"])
    outside = "hors plage d’affichage"
    # L’ouverture (u64) tient dans les 20 derniers chiffres. Comparer la
    # longueur, le préfixe sans ses zéros finaux, puis ces 20 chiffres.
    mantissa, _, exponent = raw.lower().partition("e")
    whole, _, fraction = mantissa.partition(".")
    try:
        with localcontext() as context:
            context.prec = len(raw) + 21
            context.Emax = MAX_EMAX
            zeros = Decimal(exponent or "0") - len(fraction)
            if zeros >= 20:
                # L’exposant lui-même peut dépasser la capacité d’un entier machine.
                digits = (whole + fraction).lstrip("0")
                if digits:
                    return (0, len(digits) + zeros, digits.rstrip("0"), opened), outside
            delay = Decimal(raw)
            if delay.is_finite() and delay >= 0 and delay == delay.to_integral_value():
                digits = format(delay + opened, ".0f")
                key = (0, len(digits), digits[:-20].rstrip("0"), int(digits[-20:]))
                return key, deadline(int(digits)) if delay < 2**64 else outside
    except InvalidOperation:
        pass
    return (1,), outside


def show_expiry(flow):
    clock = flow.get("clock") or {}
    if clock.get("kind") == "available":
        value = clock["value"]
        if value.get("timeoutMs") is not None:
            _, expiry = decision_expiry(value)
            print("Échéance de la décision", expiry, flush=True)


def choose(choices):
    print("Choix disponibles", display(choices))
    choice = input("Votre choix (Entrée pour quitter) > ")
    if not choice:
        raise EOFError
    if choice not in choices:
        raise RuntimeError("Choix inconnu. Aucune réponse envoyée.")
    return choice


def public_field(name, field, content):
    """Écarter les champs privés et les demandes explicites d’identifiants."""
    if (field.get("writeOnly") or field.get("readOnly")
            or field.get("format") == "password" or name.casefold() == "pin"):
        return False
    labels = [name, field.get("title", ""), field.get("description", ""),
              content["question"], content.get("expectedResponse", "")]
    text = unicodedata.normalize("NFKD", " ".join(labels).casefold())
    compact = "".join(c for c in text if c.isalnum())
    return not any(word in compact for word in (
        "password", "passwd", "motdepasse", "secret", "apikey", "cleapi", "privatekey",
        "cleprivee", "token", "jetondacces",
    ))


def mcp_answer(content):
    """Ne proposer que le formulaire MCP public à un seul champ texte."""
    contract = content.get("answerContract")
    if not isinstance(contract, dict) or contract.get("kind") != "available":
        raise RuntimeError("Contrat de réponse MCP indisponible.")
    value = contract.get("value")
    if not isinstance(value, dict) or value.get("protocol") != "mcp":
        raise RuntimeError("Contrat de réponse MCP indisponible.")
    raw = value.get("schemaJson") or ""
    try:
        schema = json.loads(raw, parse_int=str, parse_float=str)
        properties = schema["properties"]
        form = properties["content"]
        (name, field), = form["properties"].items()
        supported = (
            schema["type"] == form["type"] == "object"
            and schema["required"] == ["action"]
            and properties["action"]["enum"] == ["accept", "decline", "cancel"]
            and form.get("required", []) in ([], [name])
            and field["type"] == "string" and name.strip()
            and content["question"].strip() not in ("", "Content unavailable")
            and public_field(name, field, content)
        )
    except (ValueError, KeyError, TypeError, AttributeError):
        supported = False
    if not supported:
        raise RuntimeError("Ce client exige une question MCP à un seul champ texte public.")
    print("Question MCP", display(content["question"]))
    if content.get("expectedResponse"):
        print("Réponse attendue", display(content["expectedResponse"]))
    print("Contrat de réponse", display_message(raw))
    print("La réponse sera enregistrée par l’hôte et destinée à l’outil. Ne saisissez aucun secret.")
    actions = {"répondre": "accept", "refuser": "decline", "annuler": "cancel"}
    answer = {"action": actions[choose(list(actions))]}
    if answer["action"] == "accept":
        text = input(f"Texte public pour {display(name)} (Entrée pour quitter) > ")
        if not text.strip():
            raise EOFError
        choose(["envoyer"])
        answer["content"] = {name: text}
    return {"kind": "question", "answerJson": json.dumps(answer, ensure_ascii=False)}


def open_flow(request):
    try:
        flow = json.loads(request.get("flowJson") or "{}")
    except (ValueError, TypeError):
        flow = None
    if (request.get("status") != "open" or not isinstance(flow, dict)
            or not isinstance(flow.get("content"), dict)
            or not isinstance(flow.get("state"), dict) or flow["state"].get("kind") != "open"
            or not isinstance(flow.get("workIds"), list)
            or not all(isinstance(work, str) and work for work in flow["workIds"])
            or any(not flow.get(key) or flow[key] != request.get(key)
                   for key in ("id", "revision", "workIds"))):
        raise RuntimeError("Impossible de vérifier l’ouverture de la demande.")
    return flow


def decision_opened(flow):
    clock = flow.get("clock") or {}
    if (not isinstance(clock, dict) or clock.get("kind") != "available"
            or not isinstance(clock.get("value"), dict)):
        raise RuntimeError("Impossible de vérifier l’ouverture de la demande.")
    opened = clock["value"].get("openedAtMs")
    if not isinstance(opened, str) or not opened.isdecimal():
        raise RuntimeError("Impossible de vérifier l’ouverture de la demande.")
    return int(opened)


def decision(request, *, all_requests=False):
    flow = open_flow(request)
    content = flow["content"]
    kind = content.get("kind")
    print("Demande", display(request["id"]), "révision", display(request["revision"]))
    if kind == "flowChoice":
        print(display(content["title"]))
        show_expiry(flow)
        if content.get("description"):
            print(display(content["description"]))
        if content.get("messageJson"):
            print(display_message(content["messageJson"]))
        choices = content.get("choices")
        if not isinstance(choices, list) or not choices or not all(isinstance(s, str) for s in choices):
            raise RuntimeError("Le contenu de la décision ne peut pas être vérifié.")
        choice = choose(choices)
        return {"kind": "approval", "choice": choice, "comment": input("Commentaire > ")}
    if not all_requests:
        raise RuntimeError("Cette demande nécessite review avec --all-requests.")
    print("Ouverture", deadline(decision_opened(flow)))
    show_expiry(flow)
    if kind == "question":
        return mcp_answer(content)
    if kind == "plan":
        plan = content.get("plan") or ""
        if not isinstance(plan, str) or plan.strip() in ("", "Content unavailable"):
            raise RuntimeError("Plan indisponible.")
        print("Plan proposé", display(plan))
        allow = "approuver"
    elif kind == "actionApproval":
        raw = content.get("actionJson") or ""
        try:
            native = json.loads(raw, parse_int=str, parse_float=str)["nativeRequest"]
            method, params = native["method"], native["params"]
        except (ValueError, KeyError, TypeError):
            raise RuntimeError("Détails de l’action indisponibles.") from None
        if not (isinstance(method, str) and method.strip() and isinstance(params, dict) and params):
            raise RuntimeError("Détails de l’action indisponibles.")
        print("Action demandée", display(content.get("title", "")))
        print(display_message(raw))
        allow = "autoriser"
    else:
        raise RuntimeError("Type de demande inconnu. Aucune réponse envoyée.")
    reply = choose([allow, "refuser"])
    if kind == "plan" and reply == "refuser":
        print("Un commentaire peut demander une révision du plan. Laissez vide pour le refuser.")
    return {"kind": "decision", "decision": "yes" if reply == allow else "no",
            "comment": input("Commentaire > ")}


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


def page_items(call, first, op, key, **scope):
    """Parcourir une seule révision, sans accepter un curseur immobile."""
    page = first
    total = int(first["total"])
    offset = 0
    while True:
        if (page["scope"] != first["scope"] or page["total"] != first["total"]
                or page.get("revision") != first.get("revision")):
            raise RuntimeError("Les pages ne décrivent pas le même état.")
        offset += len(page[key])
        yield from page[key]
        cursor = page["nextPage"]
        if cursor is None:
            if offset != total:
                raise RuntimeError("La liste reçue est incomplète.")
            return
        if not page[key] or cursor["offset"] != offset or offset >= total:
            raise RuntimeError("Le curseur ne correspond pas à la page reçue.")
        page = call(op, continuation=cursor, **scope)


def complete_pages(call, first, op, key, **scope):
    if first["nextPage"] is not None:
        first[key] = list(page_items(call, first, op, key, **scope))
        first["nextPage"] = None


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


def request_label(content):
    kind = content.get("kind")
    if kind == "flowChoice" and "title" in content:
        return display(content["title"])
    return {"flowChoice": "Choix du workflow", "plan": "Plan", "actionApproval": "Autorisation d’action",
            "question": "Question MCP"}.get(kind, "Demande non reconnue")


def read_inbox(call):
    for _ in range(3):
        requests = []
        unavailable = offset = 0
        page = call("inbox")
        try:
            while True:
                requests.extend(page["requests"])
                unavailable += page.get("unavailableRequests", 0)
                cursor = page["nextPage"]
                if cursor is None:
                    return requests, unavailable
                # Le décalage inclut les demandes écartées par l’hôte.
                if (not isinstance(cursor, dict) or type(cursor.get("offset")) is not int
                        or cursor["offset"] <= offset or not isinstance(cursor.get("cursor"), str)
                        or not cursor["cursor"]):
                    raise RuntimeError("Le curseur des décisions n’avance plus.")
                offset = cursor["offset"]
                page = call("inbox", continuation=cursor)
        except PageChanged:
            continue
    raise RuntimeError("Les décisions changent encore. Relancez inbox.")


def show_inbox(call):
    requests, unavailable = read_inbox(call)
    rows = []
    for request in requests:
        order, expiry = decision_expiry(request)
        fields = ["Démarrage " + display(request["startRequestId"]),
                  "systemStartId " + display(request["systemStartId"]),
                  "demande " + display(request["requestId"]), "révision " + display(request["revision"]),
                  request_label({"kind": request["kind"]})]
        if request["paused"]:
            fields.append("exécution en pause")
        fields.append("échéance " + expiry if request["timeoutMs"] is not None else expiry)
        rows.append((order, " · ".join(fields)))
    for _, line in sorted(rows, key=lambda row: row[0]):
        print(line)
    if unavailable:
        print("Décisions indisponibles", unavailable)
    elif not rows:
        print("Aucune décision ouverte.")
    if rows:
        print("Pour examiner une seule décision, utilisez review CLÉ --decision-id ID (champ demande).")
        if any(request["kind"] != "flowChoice" for request in requests):
            print("Pour les plans, les actions et les questions, ajoutez --all-requests.")


def decision_outcome(state):
    kind = state["kind"]
    if kind not in ("resolved", "consumed"):
        return {
            "expired": "échéance dépassée", "cancelled": "décision annulée",
            "submitted": "réponse déposée, arbitrage en attente",
            "uncertain": "remise incertaine, ne renvoyez pas la réponse",
        }.get(kind, "sans décision")
    resolution = state.get("resolution") or {}
    answer = (resolution.get("answer") or {}).get("answer") or {}
    if resolution.get("accepted") is not True:
        return "sans décision"
    suffix = " (remise non confirmée)" if kind == "resolved" else ""
    if "choice" in answer:
        return display(answer["choice"]) + suffix
    if answer.get("decision") in ("yes", "no"):
        return ("accord" if answer["decision"] == "yes" else "refus") + suffix
    if answer.get("kind") == "question":
        # Le texte d’une réponse ne doit pas être repris dans le bilan.
        try:
            action = json.loads(answer["answerJson"], parse_int=str)["action"]
        except (ValueError, KeyError, TypeError):
            return "réponse non vérifiable"
        return {"accept": "réponse acceptée", "decline": "refus",
                "cancel": "annulation"}.get(action, "sans décision") + suffix
    return "sans décision"


def finish(call, query, page, *, once=False):
    # Plusieurs observateurs peuvent atteindre le verdict au même instant.
    # Réessayer uniquement la lecture, jamais le dépôt d’une décision.
    delays = iter(()) if once else iter((0.05, 0.1, 0.2, 0.4, 0.8))
    pending = 0 if once else 3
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
        if "state" in flow:
            print(request_label(flow["content"]), "→", decision_outcome(flow["state"]),
                  "· demande", display(request["id"]))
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


def show_works(request, activations):
    """Un même libellé peut désigner des décisions dans plusieurs branches."""
    for identifier in request.get("workIds", []):
        work = activations.get(identifier) or {}
        if work.get("step"):
            print("Étape concernée", display(work["step"]), flush=True)
        if work.get("nearestFanoutIndex") is not None:
            print("Indice de l’élément", display(work["nearestFanoutIndex"]), flush=True)
        if work.get("agent"):
            print("Agent", display(work["agent"]), flush=True)
        if not work.get("step") or len(request["workIds"]) > 1:
            print("Travail", display(identifier), flush=True)


def report_transition(request, seen, paused):
    identifier = request["id"]
    status = request["status"]
    previous = seen.get(identifier)
    if previous == status:
        return
    seen[identifier] = status
    if previous is None and (status == "consumed" or (status == "cancelled" and not paused)):
        return
    # Ne jamais reprendre le texte d’une réponse privée pour signaler une transition.
    label = {
        "unavailable": "Décision indisponible",
        "submitted": "Réponse déposée, arbitrage en attente",
        "resolved": "Décision enregistrée, remise en attente",
        "consumed": "Remise confirmée",
        "uncertain": "Remise incertaine, ne renvoyez pas la réponse",
        "expired": "Échéance dépassée",
        "cancelled": "Décision annulée",
    }.get(status, "État de la demande inconnu")
    print(label, display(identifier), flush=True)


def decision_by_id(snapshot, query, identifier):
    """Ne retenir qu’une seule occurrence, même si une autre est déjà close."""
    view, humans = snapshot["projection"], snapshot["humans"]
    scope = {"source": query["source"], "systemStartId": query["systemStartId"]}
    if (view.get("scope") != query or humans["scope"] != scope
            or view["stopping"] or view["verdict"] is not None or view.get("stopResolution") is not None
            or view.get("stopRecoveryQuarantined") or view.get("terminationUncertain")):
        raise RuntimeError("Impossible de vérifier cette exécution. Aucune réponse envoyée.")
    matches = [item for item in humans["requests"] if item["id"] == identifier]
    if (len(matches) != 1 or matches[0]["status"] != "open"
            or ("total" in humans and int(humans["total"]) != len(humans["requests"]))):
        raise RuntimeError("Décision absente, close ou ambiguë. Aucune réponse envoyée. Consultez inbox.")
    flow = open_flow(matches[0])
    if flow.get("scope") != scope:
        raise RuntimeError("Impossible de vérifier cette décision. Aucune réponse envoyée.")
    decision_opened(flow)
    return matches[0]


def observe(call, query, interactive, seen, *, all_requests=False, once=False, decision_id=None):
    page = None
    previous = None
    last_state = "running"
    warned = set()
    while True:
        page = read_snapshot(call, query, page)
        snapshot = page["snapshot"]
        view, humans = snapshot["projection"], snapshot["humans"]
        activations = {item["value"].get("id"): item["value"] for item in view["items"]
                       if item["kind"] == "activation"}
        if decision_id is not None:
            request = decision_by_id(snapshot, query, decision_id)
            if view.get("paused"):
                print("Exécution en pause. Les échéances continuent de courir.", flush=True)
            show_works(request, activations)
            return request
        for flag, message in (
            ("stopRecoveryQuarantined", "Récupération de l’arrêt en quarantaine."),
            ("terminationUncertain", "Fin physique du travail non confirmée par l’hôte."),
        ):
            if view.get(flag) and flag not in warned:
                print(message, flush=True)
                warned.add(flag)
        if view["verdict"] is not None or view.get("stopResolution") is not None:
            finish(call, query, page, once=once)
            return None
        state = "stopping" if view["stopping"] else "paused" if view.get("paused") else "running"
        if state != last_state:
            if state == "stopping":
                print("Arrêt en cours.", flush=True)
            elif state == "paused":
                print("Exécution en pause. Les échéances continuent de courir. "
                      "Une demande d’action peut être retirée. "
                      "La suite attend la commande resumeRun.", flush=True)
            else:
                print("Exécution reprise.", flush=True)
            last_state = state
        active = active_steps(call, query, view)
        if active != previous:
            print("Étapes actives", display(active), flush=True)
            previous = active
        if once:
            print("Révision", display(view["revision"]))
            for work in activations.values():
                if work.get("agent") and work["phase"] != "done":
                    print("Agent", display(work["agent"]), "étape", display(work["step"]),
                          "activation", display(work["id"]))
        blocked = None
        for request in humans["requests"]:
            if request["status"] != "open":
                report_transition(request, seen, state == "paused")
                continue
            if request["id"] in seen or state == "stopping":
                continue
            flow = json.loads(request.get("flowJson") or "{}")
            content = flow.get("content", {})
            if interactive:
                kind = content.get("kind")
                if kind == "flowChoice" and not content.get("choices"):
                    blocked = "Le contenu de la décision ne peut pas être vérifié."
                elif kind not in ("flowChoice", "plan", "actionApproval", "question"):
                    blocked = "Type de demande inconnu. Aucune réponse envoyée."
                elif kind != "flowChoice" and not all_requests:
                    blocked = "Cette demande nécessite review avec --all-requests."
                else:
                    if flow.get("scope") != humans["scope"]:
                        raise RuntimeError("La demande ne correspond pas à cette exécution.")
                    show_works(request, activations)
                    return request
                continue
            print("Décision en attente", request_label(content), display(request["id"]), flush=True)
            show_works(request, activations)
            show_expiry(flow)
            seen[request["id"]] = "open"
        if blocked:
            raise RuntimeError(blocked)
        if once:
            return None
        page = read_changes(call, query, page["cursor"], follow=True)


def decision_target(request):
    flow = json.loads(request["flowJson"])
    # L’observation et les compteurs des travaux évoluent pendant la saisie.
    value = (flow.get("clock") or {}).get("value") or {}
    value.pop("observedAtMs", None)
    value.pop("works", None)
    return request["revision"], request["workIds"], flow


def check_current(call, query, request):
    """Un consentement porte sur la demande affichée avant la déconnexion."""
    snapshot = read_snapshot(call, query)["snapshot"]
    current = decision_by_id(snapshot, query, request["id"])
    if decision_target(current) != decision_target(request):
        raise RuntimeError("La demande a changé ou a pris fin. Aucune réponse envoyée.")


def control(call, query, args):
    # Un reçu identifie une commande, y compris si elle est rejouée.
    # Seule une observation ultérieure établit l’état courant.
    if args.action == "stop":
        receipt = call("stop", systemStartId=query["systemStartId"], requestId=args.operation_id)
        print("État de la demande d’arrêt", display(receipt))
        return
    if args.activation_id is None:
        action = {"kind": "pauseRun" if args.action == "pause" else "resumeRun"}
    else:
        action = {"kind": "interruptWork" if args.action == "pause" else "resumeWork",
                  "activationId": args.activation_id}
    receipt = call("controlRun", input={"scope": query, "requestId": args.operation_id, "action": action})
    print("Reçu de la commande", display(args.operation_id), display(receipt))


def deliver(call, query, args):
    receipt = call("deliver", input={
        "scope": query, "deliveryId": args.operation_id, "agentName": args.agent,
        "instance": args.instance, "delivery": args.mode,
        "messageJson": read_message(args.message_file, MAX_MESSAGE_BYTES),
    })
    if receipt["scope"] != query or receipt["deliveryId"] != args.operation_id:
        raise RuntimeError("Reçu inattendu. Vérifiez la livraison avant tout nouvel envoi.")
    print("Message enregistré par l’hôte", display({
        key: receipt[key] for key in ("deliveryId", "eventId", "revision")
    }))
    print("Consultez delivery avec la même clé ou sessions pour vérifier la remise à l’agent.")


def show_activation_id(identifier, label="Activation"):
    if identifier.isprintable():
        print(label, identifier)
    else:
        print(label, "(chaîne JSON)", json.dumps(identifier, ensure_ascii=True))


def show_delivery(call, query, args):
    report = call("lookupDelivery", query=query, deliveryId=args.operation_id)
    if report["scope"] != query or report["deliveryId"] != args.operation_id:
        raise RuntimeError("La remise ne correspond pas à cette exécution ou à cette clé.")
    fields = ("deliveryId", "revision", "verdict", "stopping", "terminationUncertain", "paused", "stopAttested")
    print("Livraison", display({key: report[key] for key in fields if key in report}))
    active = report["verdict"] is None and not report["stopping"] and not report.get("stopAttested")
    if report.get("stopAttested"):
        print("Arrêt attesté par un opérateur. Cette attestation ne confirme pas la remise du message.")
    elif active and report.get("paused"):
        print("Exécution en pause. Un message ne lève pas la pause globale.")
    if report["terminationUncertain"]:
        print("Fin physique du travail non confirmée par l’hôte.")
    delivery = report["delivery"]
    if delivery is None:
        note = " Un envoi en cours peut encore être accepté." if active else ""
        print("Aucun reçu pour cette clé à cette révision." + note)
        return
    print("Reçu", display({
        key: delivery[key] for key in ("eventId", "acceptedRevision", "agentName", "instance", "delivery")
    }))
    show_activation_id(delivery["activationId"])
    keys = ("phase", "sequence", "statuses", "admitted", "targetActivationId", "steerFailure", "steeredInto")
    print("Remise", display({key: delivery[key] for key in keys if delivery.get(key) is not None}))
    if delivery["admitted"]:
        print("Travail admis par l’hôte. L’envoi au fournisseur n’est pas garanti.")
    if delivery.get("steerFailure") == "STEER_UNCERTAIN":
        print("Remise incertaine. Ne renvoyez pas le message sous une nouvelle clé.")
    elif delivery.get("steeredInto") is not None:
        show_activation_id(delivery["steeredInto"], "Guidage reçu par le travail")
    elif "fallback" in delivery["statuses"]:
        print("Le message est repassé en file pour un travail distinct.")
    elif delivery.get("targetActivationId") is not None and "consumed" not in delivery["statuses"]:
        print("La cible seule ne confirme pas la réception du message.")


def show_sessions(call, query):
    # Conserver uniquement les métadonnées, jamais le contenu des messages.
    for attempt in range(3):
        first = call("inspect", query=query)
        if first["scope"] != query:
            raise RuntimeError("L’inventaire ne correspond pas à cette exécution.")
        agents = []
        try:
            for item in page_items(call, first, "inspect", "items", query=query):
                if item["kind"] == "activation" and item["value"].get("agent"):
                    work = item["value"]
                    message = work.get("message") or {}
                    delivery = None
                    if work["step"] is None and message.get("sender") == "host":
                        keys = ("sequence", "delivery", "statuses", "targetActivationId", "steerFailure")
                        delivery = {key: message[key] for key in keys if message.get(key) is not None}
                    agents.append((work["id"], work["agent"], work["step"], work["phase"], delivery))
            break
        except PageChanged:
            if attempt == 2:
                raise RuntimeError("Les activations changent encore. Relancez sessions.") from None
    print("Révision", display(first["revision"]))
    if not agents:
        print("Aucune activation d’agent.")
    for identifier, name, step, phase, delivery in agents:
        show_activation_id(identifier)
        print("Agent", display(name), "étape", display(step), "phase", display(phase))
        if delivery:
            print("Remise", display(delivery))


def show_usage(call, query):
    # Les ventilations couvrent toutes les admissions dès la première page.
    report = call("usage", query=query)
    if report["scope"] != query:
        raise RuntimeError("Les compteurs ne correspondent pas à cette exécution.")

    def summary(group):
        counts = {key: group[key] for key in ("activations", "missing", "partial", "inconsistent")}
        for metric in ("inputTokens", "outputTokens", "costNanoUsd"):
            counts[metric] = group["metrics"][metric]
        return display(counts)

    print("Révision", display(report["revision"]))
    print("Total", summary(report["totals"]))
    for label, key in (("Harnais", "byHarness"), ("Agent", "byAgent"), ("Modèle", "byModel")):
        for name, group in report[key].items():
            print(label, display(name), summary(group))


def show_activation(call, query, args):
    result = call(args.action, systemStartId=query["systemStartId"], activationId=args.activation_id)
    if args.action == "session":
        if result["systemStartId"] != query["systemStartId"] or result["activationId"] != args.activation_id:
            raise RuntimeError("La session ne correspond pas à cette activation.")
        print("Session", display(result, indent=2))
        return
    response = result["response"]
    if response is None:
        print("Aucune réponse acceptée.")
        return
    print("Réponse acceptée", display(response["finishedBy"]))
    print("Texte", display(response.get("text")))
    for name, raw in response["results"].items():
        print("Résultat", display(name), display_message(raw))


def main():
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    host_reads = {"runs": show_runs, "capacity": show_capacity, "inbox": show_inbox}
    controls = ("pause", "resume", "stop")
    details = ("session", "response")
    parser.add_argument("action", choices=[*host_reads, "start", "status", "watch", "review", *controls,
                                          "deliver", "delivery", "sessions", *details, "usage"],
                        help="runs liste les démarrages, capacity indique la capacité de l’hôte "
                        "et inbox réunit les décisions ouvertes. "
                        "deliver dépose un message. delivery consulte sa remise sans renvoi. "
                        "sessions liste les activations et les remises, "
                        "session détaille un travail, "
                        "response lit son résultat accepté et usage récapitule la consommation")
    parser.add_argument("request", nargs="?", help="clé de démarrage obligatoire sauf pour runs, capacity et inbox")
    parser.add_argument("--data", required=True, help="répertoire du serveur local")
    parser.add_argument("--host", default="argentic-host", help="chemin du binaire")
    parser.add_argument("--all-requests", action="store_true",
                        help="avec review, inclure les plans, les actions et les questions MCP texte")
    parser.add_argument("--decision-id", action="append", metavar="ID",
                        help="avec review, examiner uniquement la demande indiquée par inbox puis quitter")
    entry = parser.add_mutually_exclusive_group()
    entry.add_argument("--entry-file", help="avec start, fichier du message JSON d’entrée en UTF-8")
    entry.add_argument("--no-entry", action="store_true", help="avec start, document sans graphe")
    parser.add_argument("--operation-id", help="clé stable obligatoire pour deliver, delivery, pause, resume et stop. "
                        "Chaque arrêt exige une clé unique pour tout le répertoire de données")
    parser.add_argument("--activation-id", help="identifiant affiché par sessions, obligatoire pour "
                        "session et response, facultatif pour pause et resume")
    delivery = parser.add_argument_group(
        "deliver", "Le reçu confirme le dépôt auprès de l’hôte. "
        "Une livraison peut libérer une suspension individuelle. "
        "Dans un graphe, seule une instance suspendue peut être ciblée."
    )
    delivery.add_argument("--agent", help="nom exact de l’agent destinataire")
    delivery.add_argument("--instance", help="nom de l’instance. Omettez ce paramètre pour l’instance "
                                            "partagée. La valeur new est interdite")
    delivery.add_argument("--mode", choices=("queue", "steer"),
                          help="queue pour un nouveau travail, steer pour guider le travail en cours")
    delivery.add_argument("--message-file", help="fichier JSON en UTF-8 de 1 000 000 octets au maximum")
    args = parser.parse_intermixed_args()
    if args.action in host_reads:
        if args.request is not None:
            parser.error("runs, capacity et inbox s’utilisent sans clé de démarrage")
    elif args.request is None:
        parser.error("Indiquez la clé de démarrage pour cette commande.")
    if args.all_requests and args.action != "review":
        parser.error("--all-requests s’utilise avec review")
    if args.decision_id and (
        args.action != "review" or len(args.decision_id) != 1 or not args.decision_id[0].strip()
    ):
        parser.error("--decision-id s’utilise une seule fois avec review et un identifiant non vide")
    decision_id = args.decision_id[0] if args.decision_id else None
    if (args.entry_file is not None or args.no_entry) and args.action != "start":
        parser.error("--entry-file et --no-entry s’utilisent avec start")
    if args.action in (*controls, "deliver", "delivery"):
        if not args.operation_id or (args.action != "delivery" and args.operation_id.isspace()):
            parser.error("Indiquez --operation-id pour cette commande.")
    elif args.operation_id is not None:
        parser.error("--operation-id s’utilise avec deliver, delivery, pause, resume ou stop")
    if args.action in ("deliver", "delivery") and len(args.operation_id.encode("utf-8")) > 128:
        parser.error("La clé de livraison dépasse 128 octets.")
    if args.action == "deliver":
        if not (args.agent and args.agent.strip() and args.mode and args.message_file):
            parser.error("Indiquez --agent, --mode et --message-file pour deliver.")
        if args.instance is not None and (
            args.instance == "new" or not re.fullmatch(r"[a-zA-Z0-9_-]{1,64}", args.instance)
        ):
            parser.error("Choisissez une instance nommée valide ou omettez --instance pour l’instance partagée.")
    elif any(value is not None for value in (args.agent, args.instance, args.mode, args.message_file)):
        parser.error("--agent, --instance, --mode et --message-file s’utilisent avec deliver")
    if args.action in details and args.activation_id is None:
        parser.error("Indiquez --activation-id à partir de la liste sessions")
    if args.activation_id is not None and (
        args.action not in ("pause", "resume", *details) or not args.activation_id.strip()
    ):
        parser.error("--activation-id exige un identifiant non vide et pause, resume, session ou response")
    with connection(args) as call:
        if args.action in host_reads:
            return host_reads[args.action](call)
        run = locate(call, args)
        identity = run["receipt"]["identity"]
        scope = {"source": run["source"], "systemStartId": identity["systemStartId"]}
        query = {**scope, "snapshotId": identity["snapshotId"]}
        if decision_id is not None:
            print("Démarrage", display(args.request), "· systemStartId", display(scope["systemStartId"]), flush=True)
        else:
            print("Exécution", display(query), flush=True)
        if args.action in controls:
            return control(call, query, args)
        if args.action == "deliver":
            return deliver(call, query, args)
        if args.action == "delivery":
            return show_delivery(call, query, args)
        if args.action == "sessions":
            return show_sessions(call, query)
        if args.action in details:
            return show_activation(call, query, args)
        if args.action == "usage":
            return show_usage(call, query)
        if args.action == "status":
            return observe(call, query, False, {}, once=True)
        if args.action == "start":
            return
    seen = {}
    while True:
        with connection(args) as call:
            request = observe(call, query, args.action == "review", seen,
                              all_requests=args.all_requests, decision_id=decision_id)
        if request is None:
            return
        # Ne réserver aucune connexion pendant la réflexion de la personne.
        answer = decision(request, all_requests=args.all_requests)
        with connection(args) as call:
            check_current(call, query, request)
            receipt = call("answer", input={
                "scope": scope, "requestId": request["id"],
                "expectedRevision": request["revision"],
                "answerId": "review-" + request["id"], "answer": answer,
            })
        print("Réponse déposée", display(receipt))
        if decision_id is not None:
            return
        seen[request["id"]] = "submitted"


if __name__ == "__main__":
    try:
        main()
    except (KeyboardInterrupt, EOFError):
        print("\nClient détaché.", file=sys.stderr)
    except (RuntimeError, OSError, ValueError, KeyError) as error:
        sys.exit(str(error))
