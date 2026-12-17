"""Offline checks. The only required external tool is Docker Compose."""
import json
from pathlib import Path
import subprocess
import unittest

ROOT = Path(__file__).resolve().parents[1]


def compose(*profiles):
    args = ["docker", "compose", "--env-file", ".env.example"]
    for profile in profiles:
        args.extend(["--profile", profile])
    data = subprocess.check_output(args + ["config", "--format", "json"], cwd=ROOT)
    return json.loads(data)["services"]


class PortableStack(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.services = compose("full")

    def test_core_build_without_host_dependencies(self):
        core = compose()
        self.assertEqual(set(core), {"rustfs", "s3-init", "hive-metastore", "spark-iceberg", "greenplum"})
        self.assertEqual(core["rustfs"]["image"], "rustfs/rustfs:1.0.7")
        self.assertIn("build", core["s3-init"])
        self.assertEqual(core["s3-init"]["depends_on"]["rustfs"]["condition"], "service_healthy")
        self.assertIn("build", core["spark-iceberg"])
        for service in self.services.values():
            for v in service.get("volumes", []):
                if v["type"] == "bind":
                    self.assertFalse(v["source"].endswith(".jar"))
                    self.assertTrue(Path(v["source"]).exists(), v["target"])

    def test_windows_eol(self):
        rules = (ROOT / ".gitattributes").read_text()
        self.assertIn("*.sh text eol=lf", rules)
        for f in [*ROOT.glob("init/*/*.sh"), *ROOT.glob("*/*.sh")]:
            self.assertNotIn(b"\r", f.read_bytes(), str(f))

    def test_nifi_checks_its_listening_interface(self):
        check = self.services["nifi"]["healthcheck"]["test"]
        self.assertEqual(check[:2], ["CMD", "curl"])
        self.assertIn("--fail", check)
        self.assertIn("https://nifi:8443/nifi/", check)

    def test_private_ports(self):
        ports = [p for spec in self.services.values() for p in spec.get("ports", [])]
        self.assertGreater(len(ports), 0)
        self.assertEqual({p.get("host_ip") for p in ports}, {"127.0.0.1"})
        self.assertEqual(len(ports), len({p["published"] for p in ports}))

    def test_shared_airflow_logs(self):
        logs = [vol for name, svc in self.services.items() if name.startswith("airflow-")
                for vol in svc.get("volumes", []) if vol["target"] == "/opt/airflow/logs"]
        self.assertEqual(len(logs), 4)
        self.assertEqual({vol["type"] for vol in logs}, {"volume"})
        self.assertEqual(len({vol["source"] for vol in logs}), 1)

    def test_shared_storage(self):
        storage = self.services["rustfs"]["environment"]
        for service in ("s3-init", "python", "spark-iceberg", "airflow-scheduler"):
            env = self.services[service]["environment"]
            self.assertTrue(env["AWS_ACCESS_KEY_ID"] == storage["RUSTFS_ACCESS_KEY"])
            self.assertTrue(env["AWS_SECRET_ACCESS_KEY"] == storage["RUSTFS_SECRET_KEY"])
            self.assertEqual(env["WAREHOUSE_BUCKET"], self.services["nifi"]["environment"]["WAREHOUSE_BUCKET"])
        self.assertNotIn("minio", self.services)
        self.assertNotIn("mc-init", self.services)

    def test_airflow_3(self):
        self.assertIn("api-server", self.services["airflow-api"]["command"])
        self.assertIn("dag-processor", self.services["airflow-dag-processor"]["command"])
        self.assertTrue(self.services["airflow-scheduler"]["environment"]["AIRFLOW__CORE__EXECUTION_API_SERVER_URL"].endswith("/execution/"))

    def test_notebook_identity(self):
        args = self.services["spark-iceberg"]["build"]["args"]
        self.assertGreater(int(args["NOTEBOOK_UID"]), 0)
        self.assertGreater(int(args["NOTEBOOK_GID"]), 0)
        self.assertIn("USER lab", (ROOT / "spark/Dockerfile").read_text())

    def test_demo_profiles(self):
        self.assertTrue({"python", "kafka"} <= set(compose("kafka", "python")))
        self.assertTrue({"python", "kafka", "nifi"} <= set(compose("nifi", "kafka", "python")))
        self.assertEqual(self.services["python"]["environment"].get("NIFI_URL"), "https://nifi:8443")


if __name__ == "__main__":
    unittest.main()
