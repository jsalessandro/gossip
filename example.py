#!/usr/bin/env python3
"""
Gossip Protocol Demo
===================

这个示例演示了如何使用Gossip协议创建一个分布式节点网络。
运行多个实例来看到节点发现、消息传播和故障检测的效果。

用法:
    python example.py --node-id node1 --port 8000
    python example.py --node-id node2 --port 8001 --seed-host localhost --seed-port 8000
    python example.py --node-id node3 --port 8002 --seed-host localhost --seed-port 8000
"""

import asyncio
import argparse
import signal
import sys
from gossip_node import GossipNode

class GossipDemo:
    def __init__(self, node_id: str, host: str = "localhost", port: int = 8000):
        self.node = GossipNode(node_id, host, port)
        self.running = False
    
    async def start(self, seed_host: str = None, seed_port: int = None):
        """启动节点并加入集群"""
        print(f"🚀 Starting node {self.node.node_info.node_id} on {self.node.node_info.host}:{self.node.node_info.port}")
        
        await self.node.start()
        self.running = True
        
        if seed_host and seed_port:
            print(f"🔗 Joining cluster via {seed_host}:{seed_port}")
            await self.node.join_cluster(seed_host, seed_port)
        else:
            print("🆕 Starting as seed node")
        
        print(f"✅ Node {self.node.node_info.node_id} is ready!")
        
        asyncio.create_task(self.status_monitor())
        asyncio.create_task(self.message_sender())
    
    async def stop(self):
        """停止节点"""
        print(f"🛑 Stopping node {self.node.node_info.node_id}")
        self.running = False
        await self.node.stop()
    
    async def status_monitor(self):
        """定期打印集群状态"""
        while self.running:
            await asyncio.sleep(10)
            status = self.node.get_cluster_status()
            
            print(f"\n📊 Cluster Status for {status['node_id']}:")
            print(f"   Known nodes: {status['known_nodes']}")
            print(f"   Alive: {status['alive_nodes']}, Suspected: {status['suspected_nodes']}, Dead: {status['dead_nodes']}")
            
            if status['known_nodes'] > 1:
                print("   Nodes in cluster:")
                for node_id, node_info in status['nodes'].items():
                    if node_id != self.node.node_info.node_id:
                        print(f"     - {node_id} ({node_info['host']}:{node_info['port']}) [{node_info['state']}]")
            print()
    
    async def message_sender(self):
        """定期发送测试消息"""
        counter = 0
        while self.running:
            await asyncio.sleep(15)
            counter += 1
            
            message = f"Hello from {self.node.node_info.node_id} - Message #{counter}"
            print(f"📢 Broadcasting: {message}")
            await self.node.broadcast_user_message(message)

async def main():
    parser = argparse.ArgumentParser(description="Gossip Protocol Demo")
    parser.add_argument("--node-id", required=True, help="Unique node identifier")
    parser.add_argument("--host", default="localhost", help="Host to bind to")
    parser.add_argument("--port", type=int, required=True, help="Port to bind to")
    parser.add_argument("--seed-host", help="Seed node host for joining cluster")
    parser.add_argument("--seed-port", type=int, help="Seed node port for joining cluster")
    
    args = parser.parse_args()
    
    if (args.seed_host is None) != (args.seed_port is None):
        print("❌ Error: Both --seed-host and --seed-port must be provided together")
        sys.exit(1)
    
    demo = GossipDemo(args.node_id, args.host, args.port)
    
    def signal_handler(signum, frame):
        print(f"\n🔔 Received signal {signum}, shutting down...")
        asyncio.create_task(demo.stop())
    
    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)
    
    try:
        await demo.start(args.seed_host, args.seed_port)
        
        while demo.running:
            await asyncio.sleep(1)
            
    except KeyboardInterrupt:
        print("\n⌨️ Keyboard interrupt received")
    except Exception as e:
        print(f"❌ Error: {e}")
    finally:
        await demo.stop()
        print("👋 Goodbye!")

if __name__ == "__main__":
    print("=== Gossip Protocol Demo ===")
    print("Press Ctrl+C to stop")
    print()
    
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\n👋 Demo stopped by user")
    except Exception as e:
        print(f"❌ Demo failed: {e}")
        sys.exit(1)