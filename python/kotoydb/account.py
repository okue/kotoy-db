"""An account reached through its control plane's HTTP API, run by `kotoy control` or `kotoy start`.

    account = Account("http://10.0.0.5:8080/", token="...")  # token: by default KOTOY_TOKEN
    with account.client("osaka") as client:
        client.container("orders").upsert_item({"id": "o1", "customerId": "c1", "total": 30})
    account.failover(0, "osaka")

A control plane with several replicas takes every URL, as a list or separated by commas. Only the leader
changes the account; a request that reaches another replica is sent again to the leader it names, and a
replica that does not answer is skipped.
"""
import json
import os
import urllib.error
import urllib.parse
import urllib.request

from .client import Client, KotoyError, _binary


class Account:
    """The account behind a control plane URL: its topology, clients, failovers and membership changes."""

    def __init__(self, url, *, token=None, executable=None):
        urls = url.split(",") if isinstance(url, str) else list(url)
        self._urls = [u.strip().rstrip("/") + "/" for u in urls if u.strip()]
        if not self._urls:
            raise ValueError("Account needs a control plane URL")
        self._url = self._urls[0]
        self.token = token or os.environ.get("KOTOY_TOKEN") or None
        self.binary = _binary(executable)

    def console(self):
        """The URL of the replica this account talks to now, such as http://10.0.0.5:8080/."""
        return self._url

    def _known(self):
        """The replicas to try, in order; leaders named by replicas are added as they are learned."""
        return self._urls

    def urls(self):
        """Every control plane URL this account knows, separated by commas, as drivers and members take them."""
        return ",".join(self._known())

    def _request(self, url, path, body, timeout):
        headers = {"Content-Type": "application/json"}
        if self.token:
            headers["Authorization"] = f"Bearer {self.token}"
        request = urllib.request.Request(
            url + "api/" + path, method="POST" if body is not None else "GET",
            data=json.dumps(body).encode() if body is not None else None, headers=headers)
        with urllib.request.urlopen(request, timeout=timeout) as response:
            return json.loads(response.read())

    def _api(self, path, body=None, timeout=120):
        """Calls the replica in use; moves to the leader it names, or to the next replica when it does not answer."""
        tried = []
        url = self.console()
        known = self._known()
        while True:
            tried.append(url)
            try:
                reply = self._request(url, path, body, timeout)
                self._url = url
                return reply
            except urllib.error.HTTPError as e:
                with e:
                    error = json.loads(e.read())
                leader = error.get("leader")
                if e.code == 503 and leader and leader.rstrip("/") + "/" not in tried:
                    url = leader.rstrip("/") + "/"
                    if url not in known:
                        known.append(url)
                    continue
                raise KotoyError(error.get("error", str(e))) from None
            except (urllib.error.URLError, OSError) as e:
                untried = [u for u in known if u not in tried]
                if not untried:
                    raise KotoyError(f"no control plane replica answered: {e}") from None
                url = untried[0]

    def _live(self):
        """The topology as the control plane keeps it now."""
        return self._api("topology")

    def write_region(self, partition=0):
        """The region that commits the writes of a physical partition now."""
        spec = self._live()
        return spec["partitions"][partition].get("writeRegion", spec.get("writeRegion", spec["regions"][0]))

    def epoch(self, partition=0):
        """How many failovers the partition has had."""
        return self._live()["partitions"][partition].get("epoch", 0)

    def members_of(self, region):
        """The member numbers of a region now, including members that have yet to join."""
        return sorted(int(m) for m in self._live()["partitions"][0][region]["members"])

    def client(self, region, **options):
        """A session in region whose driver follows the control plane: Client(urls, region, token=...)."""
        return Client(self.urls(), region, token=self.token, executable=self.binary, **options)

    def replicas(self):
        """The control plane's replicas: id, site, url, and whether each leads, as the replica in use sees them."""
        return self._api("account")["replicas"]

    def failover(self, partition, region, force=False):
        """Moves a partition's writes to region. Planned (nothing lost) unless force, which also works while
        the current write region is down and undoes the writes it never sent."""
        return self._api("failover", dict(partition=partition, region=region, force=force))

    def add_member(self, region, host=None):
        """Adds a member to every group of region and returns its number.

        Under kotoy start it starts the member and returns once it has joined. Under kotoy control, host
        ("10.0.0.4" or "10.0.0.4:7100") names where it runs: start `kotoy node URL DIRECTORY REGION NUMBER`
        there, and it joins once it answers (see joined).
        """
        return self._api("members", dict(action="add", region=region, **({"host": host} if host else {})))["added"]

    def joined(self, region, member):
        """Whether the member is in the Raft configuration of every group of region."""
        rows = self._api("status")
        for row in rows:
            leaders = [m for m in row["regions"][region] if m.get("raft", {}).get("role") == "leader"]
            if not leaders or f"n{member}" not in leaders[0]["raft"]["peers"]:
                return False
        return True

    def remove_member(self, region, member):
        """Removes the member from every group of region. kotoy start also stops it and deletes its data;
        a member on another host stops by itself and keeps its data."""
        self._api("members", dict(action="remove", region=region, member=member))

    def replace_member(self, region, member):
        """Adds a new member to region, then removes member; returns the new member's number. kotoy start only."""
        return self._api("members", dict(action="replace", region=region, member=member))["added"]

    def snapshot(self):
        """Snapshots every member now, so that Raft drops the log before it. Returns each member's snapshot index."""
        return self._api("snapshot", {})

    def events(self):
        """Recent failovers and membership changes, oldest first."""
        return self._api("events")

    def lost_writes(self, partition, region):
        """Writes a forced failover undid in region, as that region recorded them."""
        query = urllib.parse.urlencode(dict(partition=partition, region=region))
        return self._api(f"lost?{query}")["entries"]
