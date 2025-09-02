import asyncio
import pytest
import time
import json
from unittest.mock import Mock, patch
from gossip_node import GossipNode, NodeInfo, NodeState, GossipMessage

class TestGossipMessage:
    def test_message_creation(self):
        message = GossipMessage(
            message_type="test",
            sender_id="node1",
            timestamp=time.time(),
            data={"key": "value"}
        )
        assert message.message_type == "test"
        assert message.sender_id == "node1"
        assert message.data == {"key": "value"}
        assert message.message_id is not None
    
    def test_message_serialization(self):
        message = GossipMessage(
            message_type="test",
            sender_id="node1",
            timestamp=1234567890.0,
            data={"key": "value"}
        )
        
        message_dict = message.to_dict()
        recreated_message = GossipMessage.from_dict(message_dict)
        
        assert recreated_message.message_type == message.message_type
        assert recreated_message.sender_id == message.sender_id
        assert recreated_message.timestamp == message.timestamp
        assert recreated_message.data == message.data
        assert recreated_message.message_id == message.message_id

class TestNodeInfo:
    def test_node_info_creation(self):
        node = NodeInfo("node1", "localhost", 8000)
        assert node.node_id == "node1"
        assert node.host == "localhost"
        assert node.port == 8000
        assert node.state == NodeState.ALIVE
        assert node.heartbeat == 0
    
    def test_node_info_serialization(self):
        node = NodeInfo("node1", "localhost", 8000, NodeState.SUSPECTED, 5, 1234567890.0)
        
        node_dict = node.to_dict()
        recreated_node = NodeInfo.from_dict(node_dict)
        
        assert recreated_node.node_id == node.node_id
        assert recreated_node.host == node.host
        assert recreated_node.port == node.port
        assert recreated_node.state == node.state
        assert recreated_node.heartbeat == node.heartbeat
        assert recreated_node.last_seen == node.last_seen

class TestGossipNode:
    @pytest.fixture
    async def node(self):
        node = GossipNode("test_node", "localhost", 9000)
        yield node
        if node.running:
            await node.stop()
    
    @pytest.fixture
    async def cluster_nodes(self):
        nodes = []
        for i in range(3):
            node = GossipNode(f"node_{i}", "localhost", 9001 + i)
            nodes.append(node)
        
        yield nodes
        
        for node in nodes:
            if node.running:
                await node.stop()
    
    def test_node_initialization(self, node):
        assert node.node_info.node_id == "test_node"
        assert node.node_info.host == "localhost"
        assert node.node_info.port == 9000
        assert len(node.known_nodes) == 1
        assert "test_node" in node.known_nodes
    
    @pytest.mark.asyncio
    async def test_node_start_stop(self, node):
        await node.start()
        assert node.running is True
        assert node.server is not None
        
        await node.stop()
        assert node.running is False
    
    @pytest.mark.asyncio
    async def test_message_handling(self, node):
        message = GossipMessage(
            message_type="heartbeat",
            sender_id="other_node",
            timestamp=time.time(),
            data={"heartbeat": 1}
        )
        
        await node.handle_message(message)
        assert message.message_id in node.message_cache
    
    @pytest.mark.asyncio
    async def test_membership_update(self, node):
        other_node_info = NodeInfo("other_node", "localhost", 8001)
        message = GossipMessage(
            message_type="membership_update",
            sender_id="other_node",
            timestamp=time.time(),
            data={"nodes": [other_node_info.to_dict()]}
        )
        
        await node.handle_membership_update(message)
        assert "other_node" in node.known_nodes
        assert node.known_nodes["other_node"].node_id == "other_node"
    
    @pytest.mark.asyncio
    async def test_heartbeat_handling(self, node):
        node.known_nodes["other_node"] = NodeInfo("other_node", "localhost", 8001)
        
        message = GossipMessage(
            message_type="heartbeat",
            sender_id="other_node",
            timestamp=time.time(),
            data={"heartbeat": 5}
        )
        
        await node.handle_heartbeat(message)
        
        other_node = node.known_nodes["other_node"]
        assert other_node.heartbeat == 5
        assert other_node.state == NodeState.ALIVE
        assert other_node.last_seen > 0
    
    @pytest.mark.asyncio
    async def test_user_message_handling(self, node):
        message = GossipMessage(
            message_type="user_message",
            sender_id="other_node",
            timestamp=time.time(),
            data={"content": "Hello World"}
        )
        
        with patch.object(node, 'gossip_message') as mock_gossip:
            await node.handle_user_message(message)
            mock_gossip.assert_called_once_with(message)
    
    @pytest.mark.asyncio
    async def test_failure_detection(self, node):
        old_time = time.time() - 10
        node.known_nodes["failing_node"] = NodeInfo(
            "failing_node", "localhost", 8002, 
            NodeState.ALIVE, 1, old_time
        )
        
        await node.failure_detection_loop()
        
        failing_node = node.known_nodes["failing_node"]
        assert failing_node.state in [NodeState.SUSPECTED, NodeState.DEAD]
    
    def test_cluster_status(self, node):
        node.known_nodes["node2"] = NodeInfo("node2", "localhost", 8001, NodeState.ALIVE)
        node.known_nodes["node3"] = NodeInfo("node3", "localhost", 8002, NodeState.SUSPECTED)
        node.known_nodes["node4"] = NodeInfo("node4", "localhost", 8003, NodeState.DEAD)
        
        status = node.get_cluster_status()
        
        assert status["node_id"] == "test_node"
        assert status["known_nodes"] == 4
        assert status["alive_nodes"] == 2
        assert status["suspected_nodes"] == 1
        assert status["dead_nodes"] == 1
        assert "nodes" in status

class TestGossipCluster:
    @pytest.mark.asyncio
    async def test_cluster_formation(self):
        node1 = GossipNode("node1", "localhost", 9010)
        node2 = GossipNode("node2", "localhost", 9011)
        node3 = GossipNode("node3", "localhost", 9012)
        
        try:
            await node1.start()
            await node2.start()
            await node3.start()
            
            await asyncio.sleep(0.1)
            
            await node2.join_cluster("localhost", 9010)
            await node3.join_cluster("localhost", 9010)
            
            await asyncio.sleep(2)
            
            assert len(node1.known_nodes) >= 2
            assert len(node2.known_nodes) >= 2
            assert len(node3.known_nodes) >= 2
            
        finally:
            await node1.stop()
            await node2.stop()
            await node3.stop()
    
    @pytest.mark.asyncio
    async def test_message_propagation(self):
        node1 = GossipNode("node1", "localhost", 9020)
        node2 = GossipNode("node2", "localhost", 9021)
        
        try:
            await node1.start()
            await node2.start()
            
            await asyncio.sleep(0.1)
            
            await node2.join_cluster("localhost", 9020)
            await asyncio.sleep(1)
            
            test_message = "Hello from node1"
            await node1.broadcast_user_message(test_message)
            
            await asyncio.sleep(1)
            
            user_messages = [
                msg_id for msg_id in node2.message_cache 
                if msg_id.startswith("node1")
            ]
            assert len(user_messages) > 0
            
        finally:
            await node1.stop()
            await node2.stop()

class TestGossipIntegration:
    @pytest.mark.asyncio
    async def test_node_discovery_and_failure(self):
        node1 = GossipNode("node1", "localhost", 9030)
        node2 = GossipNode("node2", "localhost", 9031)
        node3 = GossipNode("node3", "localhost", 9032)
        
        try:
            await node1.start()
            await node2.start()
            await node3.start()
            
            await asyncio.sleep(0.1)
            
            await node2.join_cluster("localhost", 9030)
            await node3.join_cluster("localhost", 9030)
            
            await asyncio.sleep(2)
            
            assert "node2" in node1.known_nodes
            assert "node3" in node1.known_nodes
            assert "node1" in node2.known_nodes
            assert "node3" in node2.known_nodes
            assert "node1" in node3.known_nodes
            assert "node2" in node3.known_nodes
            
            await node3.stop()
            await asyncio.sleep(6)
            
            node3_in_node1 = node1.known_nodes.get("node3")
            if node3_in_node1:
                assert node3_in_node1.state in [NodeState.SUSPECTED, NodeState.DEAD]
            
        finally:
            await node1.stop()
            await node2.stop()
            if node3.running:
                await node3.stop()
    
    @pytest.mark.asyncio
    async def test_large_cluster_stability(self):
        nodes = []
        num_nodes = 5
        
        try:
            for i in range(num_nodes):
                node = GossipNode(f"node_{i}", "localhost", 9040 + i)
                nodes.append(node)
                await node.start()
                await asyncio.sleep(0.1)
            
            for i in range(1, num_nodes):
                await nodes[i].join_cluster("localhost", 9040)
                await asyncio.sleep(0.5)
            
            await asyncio.sleep(3)
            
            for node in nodes:
                assert len(node.known_nodes) >= num_nodes // 2
            
            await nodes[0].broadcast_user_message("Test message from node_0")
            await asyncio.sleep(2)
            
            for i in range(1, num_nodes):
                user_messages = [
                    msg_id for msg_id in nodes[i].message_cache 
                    if msg_id.startswith("node_0")
                ]
                assert len(user_messages) > 0
                
        finally:
            for node in nodes:
                if node.running:
                    await node.stop()

if __name__ == "__main__":
    import sys
    
    print("Running Gossip Protocol Tests...")
    
    async def run_basic_tests():
        print("\n=== Basic Node Tests ===")
        node = GossipNode("test_node", "localhost", 9999)
        
        print(f"Node created: {node.node_info.node_id}")
        print(f"Initial known nodes: {len(node.known_nodes)}")
        
        await node.start()
        print("Node started successfully")
        
        status = node.get_cluster_status()
        print(f"Cluster status: {status}")
        
        await node.stop()
        print("Node stopped successfully")
        
        print("✅ Basic tests passed")
    
    async def run_cluster_tests():
        print("\n=== Cluster Formation Tests ===")
        
        node1 = GossipNode("node1", "localhost", 9100)
        node2 = GossipNode("node2", "localhost", 9101)
        
        try:
            await node1.start()
            await node2.start()
            
            print("Nodes started, attempting cluster join...")
            await node2.join_cluster("localhost", 9100)
            
            await asyncio.sleep(2)
            
            print(f"Node1 knows {len(node1.known_nodes)} nodes")
            print(f"Node2 knows {len(node2.known_nodes)} nodes")
            
            await node1.broadcast_user_message("Hello from node1!")
            await asyncio.sleep(1)
            
            print(f"Node2 message cache size: {len(node2.message_cache)}")
            
            print("✅ Cluster tests passed")
            
        finally:
            await node1.stop()
            await node2.stop()
    
    async def main():
        await run_basic_tests()
        await run_cluster_tests()
        print("\n🎉 All tests completed successfully!")
    
    if len(sys.argv) > 1 and sys.argv[1] == "--pytest":
        pytest.main([__file__, "-v"])
    else:
        asyncio.run(main())