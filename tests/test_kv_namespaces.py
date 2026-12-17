import pytest
from control.server import GatewayServer
from control.cli import main as cli
from control.cephutils import CephUtils
import grpc
from control.proto import gateway_pb2_grpc as pb2_grpc
import copy
import os
import time

image = "mytestdevimage1"
image2 = "mytestdevimage2"
image3 = "mytestdevimage3"
image4 = "mytestdevimage4"
image5 = "mytestdevimage5"
pool = "rbd"
rados_ns = "kvns"
subsystem1 = "nqn.2016-06.io.spdk:cnode1"
subsystem2 = "nqn.2016-06.io.spdk:cnode2"
subsystemkv1 = "nqn.2016-06.io.spdk:cnodekv1"
subsystemkv2 = "nqn.2016-06.io.spdk:cnodekv2"
group_name = "GROUPNAME"


@pytest.fixture(scope="module")
def two_gateways(config):
    """Sets up and tears down two gateways"""

    nameA = "GatewayAA"
    nameB = "GatewayBB"
    sockA = f"spdk_{nameA}.sock"
    sockB = f"spdk_{nameB}.sock"
    addr = config.get("gateway", "addr")
    config.config["gateway"]["group"] = group_name
    config.config["gateway-logs"]["log_level"] = "debug"
    config.config["gateway"]["state_update_notify"] = "False"
    config.config["gateway"]["state_update_interval_sec"] = "30"
    configA = copy.deepcopy(config)
    configB = copy.deepcopy(config)
    configA.config["gateway"]["name"] = nameA
    configA.config["gateway"]["override_hostname"] = nameA
    configA.config["spdk"]["rpc_socket_name"] = sockA
    if os.cpu_count() >= 4:
        configA.config["spdk"]["tgt_cmd_extra_args"] = "--lcores (0-1)"
    else:
        configA.config["spdk"]["tgt_cmd_extra_args"] = "--disable-cpumask-locks"
    portA = configA.getint("gateway", "port")
    configB.config["gateway"]["name"] = nameB
    configB.config["gateway"]["override_hostname"] = nameB
    configB.config["spdk"]["rpc_socket_name"] = sockB
    portB = portA + 2
    discPortB = configB.getint("discovery", "port") + 1
    configB.config["gateway"]["port"] = str(portB)
    configB.config["discovery"]["port"] = str(discPortB)
    if os.cpu_count() >= 4:
        configB.config["spdk"]["tgt_cmd_extra_args"] = "--lcores (2-3)"
    else:
        configB.config["spdk"]["tgt_cmd_extra_args"] = "--disable-cpumask-locks"

    ceph_utils = CephUtils(config)
    with (GatewayServer(configA) as gatewayA, GatewayServer(configB) as gatewayB):

        # Start gateway
        gatewayA.gw_logger_object.set_log_level("debug")
        gatewayB.gw_logger_object.set_log_level("debug")
        ceph_utils.execute_ceph_monitor_command(
            "{" + f'"prefix":"nvme-gw create", "id": "{nameA}", "pool": "{pool}", '
            f'"group": "{group_name}"' + "}"
        )
        ceph_utils.execute_ceph_monitor_command(
            "{" + f'"prefix":"nvme-gw create", "id": "{nameB}", "pool": "{pool}", '
            f'"group": "{group_name}"' + "}"
        )

        gatewayA.serve()
        gatewayB.serve()

        # Bind the client and Gateway
        channel = grpc.insecure_channel(f"{addr}:{portA}")
        pb2_grpc.GatewayStub(channel)
        channel = grpc.insecure_channel(f"{addr}:{portB}")
        pb2_grpc.GatewayStub(channel)
        yield gatewayA.gateway_rpc, gatewayB.gateway_rpc

        # Stop gateway
        gatewayA.server.stop(grace=1)
        gatewayB.server.stop(grace=1)
        gatewayA.gateway_rpc.gateway_state.delete_state()
        gatewayB.gateway_rpc.gateway_state.delete_state()


def test_create_subsystems(two_gateways, caplog):
    _, gwB = two_gateways
    portB = gwB.config.config["gateway"]["port"]
    caplog.clear()
    cli(["subsystem", "add", "--subsystem", subsystem1, "--no-group-append"])
    assert f"Adding subsystem {subsystem1}: Successful" in caplog.text
    cli(["subsystem", "add", "--subsystem", subsystem2, "--no-group-append"])
    assert f"Adding subsystem {subsystem2}: Successful" in caplog.text
    cli(["subsystem", "add", "--subsystem", subsystemkv1, "--no-group-append", "--kv"])
    assert f"Adding subsystem {subsystemkv1}: Successful" in caplog.text
    cli(["subsystem", "add", "--subsystem", subsystemkv2, "--no-group-append", "--kv"])
    assert f"Adding subsystem {subsystemkv2}: Successful" in caplog.text
    time.sleep(40)
    caplog.clear()
    cli(["--format", "json", "subsystem", "list", "--subsystem", subsystem1])
    assert f'"nqn": "{subsystem1}"' in caplog.text
    assert f'"nqn": "{subsystem2}"' not in caplog.text
    assert f'"nqn": "{subsystemkv1}"' not in caplog.text
    assert f'"nqn": "{subsystemkv2}"' not in caplog.text
    assert '"kv": false' in caplog.text
    assert '"kv": true' not in caplog.text
    caplog.clear()
    cli(["--format", "json", "subsystem", "list", "--subsystem", subsystem2])
    assert f'"nqn": "{subsystem1}"' not in caplog.text
    assert f'"nqn": "{subsystem2}"' in caplog.text
    assert f'"nqn": "{subsystemkv1}"' not in caplog.text
    assert f'"nqn": "{subsystemkv2}"' not in caplog.text
    assert '"kv": false' in caplog.text
    assert '"kv": true' not in caplog.text
    caplog.clear()
    cli(["--format", "json", "subsystem", "list", "--subsystem", subsystemkv1])
    assert f'"nqn": "{subsystem1}"' not in caplog.text
    assert f'"nqn": "{subsystem2}"' not in caplog.text
    assert f'"nqn": "{subsystemkv1}"' in caplog.text
    assert f'"nqn": "{subsystemkv2}"' not in caplog.text
    assert '"kv": false' not in caplog.text
    assert '"kv": true' in caplog.text
    caplog.clear()
    cli(["--format", "json", "subsystem", "list", "--subsystem", subsystemkv2])
    assert f'"nqn": "{subsystem1}"' not in caplog.text
    assert f'"nqn": "{subsystem2}"' not in caplog.text
    assert f'"nqn": "{subsystemkv1}"' not in caplog.text
    assert f'"nqn": "{subsystemkv2}"' in caplog.text
    assert '"kv": false' not in caplog.text
    assert '"kv": true' in caplog.text
    caplog.clear()
    cli(["--format", "json", "--server-port", portB, "subsystem", "list",
         "--subsystem", subsystem1])
    assert f'"nqn": "{subsystem1}"' in caplog.text
    assert f'"nqn": "{subsystem2}"' not in caplog.text
    assert f'"nqn": "{subsystemkv1}"' not in caplog.text
    assert f'"nqn": "{subsystemkv2}"' not in caplog.text
    assert '"kv": false' in caplog.text
    assert '"kv": true' not in caplog.text
    caplog.clear()
    cli(["--format", "json", "--server-port", portB, "subsystem", "list",
         "--subsystem", subsystem2])
    assert f'"nqn": "{subsystem1}"' not in caplog.text
    assert f'"nqn": "{subsystem2}"' in caplog.text
    assert f'"nqn": "{subsystemkv1}"' not in caplog.text
    assert f'"nqn": "{subsystemkv2}"' not in caplog.text
    assert '"kv": false' in caplog.text
    assert '"kv": true' not in caplog.text
    caplog.clear()
    cli(["--format", "json", "--server-port", portB, "subsystem", "list",
         "--subsystem", subsystemkv1])
    assert f'"nqn": "{subsystem1}"' not in caplog.text
    assert f'"nqn": "{subsystem2}"' not in caplog.text
    assert f'"nqn": "{subsystemkv1}"' in caplog.text
    assert f'"nqn": "{subsystemkv2}"' not in caplog.text
    assert '"kv": false' not in caplog.text
    assert '"kv": true' in caplog.text
    caplog.clear()
    cli(["--format", "json", "--server-port", portB, "subsystem", "list",
         "--subsystem", subsystemkv2])
    assert f'"nqn": "{subsystem1}"' not in caplog.text
    assert f'"nqn": "{subsystem2}"' not in caplog.text
    assert f'"nqn": "{subsystemkv1}"' not in caplog.text
    assert f'"nqn": "{subsystemkv2}"' in caplog.text
    assert '"kv": false' not in caplog.text
    assert '"kv": true' in caplog.text


def test_create_kv_namespace_command_line(caplog):
    caplog.clear()
    rc = 0
    try:
        cli(["namespace", "add_kv"])
    except SystemExit as sysex:
        rc = sysex.code
    assert "error: the following arguments are required: --subsystem/-n, --pool/-p" in caplog.text
    assert rc == 2
    caplog.clear()
    rc = 0
    try:
        cli(["namespace", "add_kv", "--subsystem", subsystemkv1, "--pool", pool, "--uuid", "junk"])
    except SystemExit as sysex:
        rc = sysex.code
    assert "error: --uuid value 'junk' is not a valid UUID (expected format: " \
           "xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx)" in caplog.text
    assert rc == 2


def test_create_kv_namespace_on_a_non_kv_subsystem(caplog):
    caplog.clear()
    cli(["namespace", "add_kv", "--subsystem", subsystem1, "--pool", pool,
         "--rados-namespace", rados_ns])
    assert f"Failure adding KV namespace to {subsystem1}: Subsystem is not a KV subsystem, " \
           f"only non-KV namespaces can be added to it" in caplog.text


def test_create_kv_namespace_after_non_kv_subsystem_error(caplog):
    caplog.clear()
    cli(["namespace", "add_kv", "--subsystem", subsystemkv1, "--pool", pool,
         "--rados-namespace", rados_ns])
    assert f"Adding KV namespace 1 to {subsystemkv1}: Successful" in caplog.text
    caplog.clear()
    cli(["--format", "json", "namespace", "list_kv", "--subsystem", subsystemkv1, "--nsid", "1"])
    assert '"nsid": 1,' in caplog.text
    assert '"kv": true' in caplog.text


def test_kv_namespace_not_listed_in_regular_list(caplog):
    caplog.clear()
    cli(["--format", "json", "namespace", "list", "--subsystem", subsystemkv1, "--nsid", "1"])
    assert f"Received request to list non-KV namespace with ID 1 for {subsystemkv1}" in caplog.text
    assert '"nsid": 1' not in caplog.text
    assert '"kv": true' not in caplog.text


def test_create_kv_namespace_no_subsystem_and_pool(caplog):
    caplog.clear()
    cli(["namespace", "add_kv", "--subsystem", "junk", "--pool", pool,
         "--rados-namespace", rados_ns])
    assert "Failure adding KV namespace to junk: No such subsystem" in caplog.text
    caplog.clear()
    cli(["namespace", "add_kv", "--subsystem", subsystemkv1, "--pool", "junk",
         "--rados-namespace", rados_ns])
    assert f"Failure adding KV namespace to {subsystemkv1}: " \
           "Pool junk doesn't exist" in caplog.text
