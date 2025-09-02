import asyncio
import json
import random
import time
from typing import Dict, List, Set, Tuple, Optional
from dataclasses import dataclass, asdict
from enum import Enum
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class NodeState(Enum):
    ALIVE = "alive"
    SUSPECTED = "suspected"
    DEAD = "dead"

@dataclass
class NodeInfo:
    node_id: str
    host: str
    port: int
    state: NodeState = NodeState.ALIVE
    heartbeat: int = 0
    last_seen: float = 0
    
    def to_dict(self):
        return {
            'node_id': self.node_id,
            'host': self.host,
            'port': self.port,
            'state': self.state.value,
            'heartbeat': self.heartbeat,
            'last_seen': self.last_seen
        }
    
    @classmethod
    def from_dict(cls, data):
        return cls(
            node_id=data['node_id'],
            host=data['host'],
            port=data['port'],
            state=NodeState(data['state']),
            heartbeat=data['heartbeat'],
            last_seen=data['last_seen']
        )

@dataclass
class GossipMessage:
    message_type: str
    sender_id: str
    timestamp: float
    data: Dict
    message_id: str = None
    
    def __post_init__(self):
        if self.message_id is None:
            self.message_id = f"{self.sender_id}_{self.timestamp}_{random.randint(1000, 9999)}"
    
    def to_dict(self):
        return {
            'message_type': self.message_type,
            'sender_id': self.sender_id,
            'timestamp': self.timestamp,
            'data': self.data,
            'message_id': self.message_id
        }
    
    @classmethod
    def from_dict(cls, data):
        return cls(
            message_type=data['message_type'],
            sender_id=data['sender_id'],
            timestamp=data['timestamp'],
            data=data['data'],
            message_id=data['message_id']
        )

class GossipNode:
    def __init__(self, node_id: str, host: str = "localhost", port: int = 8000):
        self.node_info = NodeInfo(node_id, host, port)
        self.known_nodes: Dict[str, NodeInfo] = {}
        self.message_cache: Set[str] = set()
        self.gossip_interval = 1.0
        self.failure_timeout = 5.0
        self.server = None
        self.running = False
        self.heartbeat_counter = 0
        
        self.known_nodes[node_id] = self.node_info
    
    async def start(self):
        """启动Gossip节点"""
        self.running = True
        self.server = await asyncio.start_server(
            self.handle_connection,
            self.node_info.host,
            self.node_info.port
        )
        
        logger.info(f"Node {self.node_info.node_id} started on {self.node_info.host}:{self.node_info.port}")
        
        asyncio.create_task(self.gossip_loop())
        asyncio.create_task(self.failure_detection_loop())
    
    async def stop(self):
        """停止Gossip节点"""
        self.running = False
        if self.server:
            self.server.close()
            await self.server.wait_closed()
        logger.info(f"Node {self.node_info.node_id} stopped")
    
    async def handle_connection(self, reader, writer):
        """处理传入连接"""
        try:
            data = await reader.read(4096)
            if data:
                message_data = json.loads(data.decode())
                message = GossipMessage.from_dict(message_data)
                await self.handle_message(message)
        except Exception as e:
            logger.error(f"Error handling connection: {e}")
        finally:
            writer.close()
            await writer.wait_closed()
    
    async def handle_message(self, message: GossipMessage):
        """处理接收到的消息"""
        if message.message_id in self.message_cache:
            return
        
        self.message_cache.add(message.message_id)
        
        if message.message_type == "membership_update":
            await self.handle_membership_update(message)
        elif message.message_type == "heartbeat":
            await self.handle_heartbeat(message)
        elif message.message_type == "user_message":
            await self.handle_user_message(message)
    
    async def handle_membership_update(self, message: GossipMessage):
        """处理成员更新消息"""
        for node_data in message.data.get('nodes', []):
            node_info = NodeInfo.from_dict(node_data)
            
            if node_info.node_id == self.node_info.node_id:
                continue
            
            if node_info.node_id not in self.known_nodes:
                self.known_nodes[node_info.node_id] = node_info
                logger.info(f"New node discovered: {node_info.node_id}")
            else:
                existing_node = self.known_nodes[node_info.node_id]
                if node_info.heartbeat > existing_node.heartbeat:
                    self.known_nodes[node_info.node_id] = node_info
        
        await self.gossip_membership()
    
    async def handle_heartbeat(self, message: GossipMessage):
        """处理心跳消息"""
        sender_id = message.sender_id
        if sender_id in self.known_nodes:
            node = self.known_nodes[sender_id]
            node.heartbeat = message.data.get('heartbeat', 0)
            node.last_seen = time.time()
            node.state = NodeState.ALIVE
    
    async def handle_user_message(self, message: GossipMessage):
        """处理用户消息"""
        logger.info(f"Received user message from {message.sender_id}: {message.data}")
        await self.gossip_message(message)
    
    async def send_message_to_node(self, target_node: NodeInfo, message: GossipMessage):
        """向指定节点发送消息"""
        try:
            reader, writer = await asyncio.open_connection(target_node.host, target_node.port)
            data = json.dumps(message.to_dict()).encode()
            writer.write(data)
            await writer.drain()
            writer.close()
            await writer.wait_closed()
        except Exception as e:
            logger.error(f"Failed to send message to {target_node.node_id}: {e}")
    
    async def gossip_loop(self):
        """主要的Gossip循环"""
        while self.running:
            await asyncio.sleep(self.gossip_interval)
            await self.send_heartbeat()
            await self.gossip_membership()
    
    async def send_heartbeat(self):
        """发送心跳"""
        self.heartbeat_counter += 1
        self.node_info.heartbeat = self.heartbeat_counter
        self.node_info.last_seen = time.time()
        
        message = GossipMessage(
            message_type="heartbeat",
            sender_id=self.node_info.node_id,
            timestamp=time.time(),
            data={'heartbeat': self.heartbeat_counter}
        )
        
        await self.gossip_message(message)
    
    async def gossip_membership(self):
        """传播成员列表"""
        nodes_data = [node.to_dict() for node in self.known_nodes.values()]
        message = GossipMessage(
            message_type="membership_update",
            sender_id=self.node_info.node_id,
            timestamp=time.time(),
            data={'nodes': nodes_data}
        )
        
        await self.gossip_message(message)
    
    async def gossip_message(self, message: GossipMessage):
        """将消息传播给随机选择的节点"""
        if message.message_id not in self.message_cache:
            self.message_cache.add(message.message_id)
        
        alive_nodes = [
            node for node in self.known_nodes.values()
            if node.node_id != self.node_info.node_id and node.state == NodeState.ALIVE
        ]
        
        if not alive_nodes:
            return
        
        gossip_targets = min(3, len(alive_nodes))
        targets = random.sample(alive_nodes, gossip_targets)
        
        for target in targets:
            await self.send_message_to_node(target, message)
    
    async def failure_detection_loop(self):
        """故障检测循环"""
        while self.running:
            await asyncio.sleep(1.0)
            current_time = time.time()
            
            for node_id, node in self.known_nodes.items():
                if node_id == self.node_info.node_id:
                    continue
                
                time_since_last_seen = current_time - node.last_seen
                
                if node.state == NodeState.ALIVE and time_since_last_seen > self.failure_timeout:
                    node.state = NodeState.SUSPECTED
                    logger.warning(f"Node {node_id} suspected failed")
                elif node.state == NodeState.SUSPECTED and time_since_last_seen > self.failure_timeout * 2:
                    node.state = NodeState.DEAD
                    logger.error(f"Node {node_id} marked as dead")
    
    async def join_cluster(self, seed_host: str, seed_port: int):
        """加入现有集群"""
        try:
            seed_node = NodeInfo("seed", seed_host, seed_port)
            message = GossipMessage(
                message_type="membership_update",
                sender_id=self.node_info.node_id,
                timestamp=time.time(),
                data={'nodes': [self.node_info.to_dict()]}
            )
            await self.send_message_to_node(seed_node, message)
            logger.info(f"Joining cluster via {seed_host}:{seed_port}")
        except Exception as e:
            logger.error(f"Failed to join cluster: {e}")
    
    async def broadcast_user_message(self, content: str):
        """广播用户消息"""
        message = GossipMessage(
            message_type="user_message",
            sender_id=self.node_info.node_id,
            timestamp=time.time(),
            data={'content': content}
        )
        await self.gossip_message(message)
    
    def get_cluster_status(self) -> Dict:
        """获取集群状态"""
        return {
            'node_id': self.node_info.node_id,
            'known_nodes': len(self.known_nodes),
            'alive_nodes': len([n for n in self.known_nodes.values() if n.state == NodeState.ALIVE]),
            'suspected_nodes': len([n for n in self.known_nodes.values() if n.state == NodeState.SUSPECTED]),
            'dead_nodes': len([n for n in self.known_nodes.values() if n.state == NodeState.DEAD]),
            'nodes': {nid: n.to_dict() for nid, n in self.known_nodes.items()}
        }