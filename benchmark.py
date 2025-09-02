#!/usr/bin/env python3
"""
Gossip Protocol Benchmark
=========================

这个脚本用于测试Gossip协议的性能和可靠性。
"""

import asyncio
import time
import statistics
from typing import List, Dict
from gossip_node import GossipNode

class GossipBenchmark:
    def __init__(self, num_nodes: int = 5):
        self.num_nodes = num_nodes
        self.nodes: List[GossipNode] = []
        self.results: Dict = {}
    
    async def setup_cluster(self):
        """设置测试集群"""
        print(f"🔧 Setting up cluster with {self.num_nodes} nodes...")
        
        base_port = 8000
        for i in range(self.num_nodes):
            node = GossipNode(f"bench_node_{i}", "localhost", base_port + i)
            self.nodes.append(node)
            await node.start()
            await asyncio.sleep(0.1)
        
        for i in range(1, self.num_nodes):
            await self.nodes[i].join_cluster("localhost", base_port)
            await asyncio.sleep(0.2)
        
        print("⏳ Waiting for cluster stabilization...")
        await asyncio.sleep(3)
        
        print("✅ Cluster setup complete")
    
    async def teardown_cluster(self):
        """清理测试集群"""
        print("🧹 Cleaning up cluster...")
        for node in self.nodes:
            if node.running:
                await node.stop()
        self.nodes.clear()
    
    async def test_node_discovery(self):
        """测试节点发现性能"""
        print("\n📡 Testing node discovery...")
        
        discovery_times = []
        
        for node in self.nodes:
            discovered_count = len([n for n in node.known_nodes.values() if n.node_id != node.node_info.node_id])
            discovery_rate = discovered_count / (self.num_nodes - 1)
            discovery_times.append(discovery_rate)
        
        avg_discovery = statistics.mean(discovery_times)
        
        print(f"   Average discovery rate: {avg_discovery:.2%}")
        print(f"   Min discovery rate: {min(discovery_times):.2%}")
        print(f"   Max discovery rate: {max(discovery_times):.2%}")
        
        self.results['node_discovery'] = {
            'average_rate': avg_discovery,
            'min_rate': min(discovery_times),
            'max_rate': max(discovery_times)
        }
    
    async def test_message_propagation(self):
        """测试消息传播性能"""
        print("\n📬 Testing message propagation...")
        
        sender = self.nodes[0]
        receivers = self.nodes[1:]
        
        initial_cache_sizes = [len(node.message_cache) for node in receivers]
        
        test_message = f"Benchmark test message at {time.time()}"
        start_time = time.time()
        
        await sender.broadcast_user_message(test_message)
        
        await asyncio.sleep(2)
        
        end_time = time.time()
        propagation_time = end_time - start_time
        
        final_cache_sizes = [len(node.message_cache) for node in receivers]
        messages_received = [final - initial for final, initial in zip(final_cache_sizes, initial_cache_sizes)]
        
        received_count = sum(1 for count in messages_received if count > 0)
        delivery_rate = received_count / len(receivers)
        
        print(f"   Propagation time: {propagation_time:.3f}s")
        print(f"   Delivery rate: {delivery_rate:.2%}")
        print(f"   Nodes that received message: {received_count}/{len(receivers)}")
        
        self.results['message_propagation'] = {
            'propagation_time': propagation_time,
            'delivery_rate': delivery_rate,
            'received_count': received_count,
            'total_receivers': len(receivers)
        }
    
    async def test_failure_detection(self):
        """测试故障检测性能"""
        print("\n🔍 Testing failure detection...")
        
        if len(self.nodes) < 3:
            print("   Skipping: Need at least 3 nodes for failure detection test")
            return
        
        victim_node = self.nodes[-1]
        monitoring_nodes = self.nodes[:-1]
        
        victim_id = victim_node.node_info.node_id
        
        print(f"   Stopping node {victim_id}...")
        await victim_node.stop()
        
        print("   Waiting for failure detection...")
        await asyncio.sleep(8)
        
        detection_count = 0
        for node in monitoring_nodes:
            if victim_id in node.known_nodes:
                victim_status = node.known_nodes[victim_id]
                if victim_status.state.value in ['suspected', 'dead']:
                    detection_count += 1
        
        detection_rate = detection_count / len(monitoring_nodes)
        
        print(f"   Failure detection rate: {detection_rate:.2%}")
        print(f"   Nodes that detected failure: {detection_count}/{len(monitoring_nodes)}")
        
        self.results['failure_detection'] = {
            'detection_rate': detection_rate,
            'detected_count': detection_count,
            'total_monitors': len(monitoring_nodes)
        }
        
        self.nodes.remove(victim_node)
    
    async def test_cluster_resilience(self):
        """测试集群弹性"""
        print("\n🛡️ Testing cluster resilience...")
        
        if len(self.nodes) < 4:
            print("   Skipping: Need at least 4 nodes for resilience test")
            return
        
        failures_to_simulate = min(2, len(self.nodes) // 2)
        
        failed_nodes = []
        for i in range(failures_to_simulate):
            victim = self.nodes[-(i+1)]
            print(f"   Simulating failure of {victim.node_info.node_id}...")
            await victim.stop()
            failed_nodes.append(victim)
            await asyncio.sleep(2)
        
        for victim in failed_nodes:
            self.nodes.remove(victim)
        
        print("   Waiting for cluster stabilization...")
        await asyncio.sleep(5)
        
        surviving_nodes = len(self.nodes)
        message_test_successful = True
        
        if surviving_nodes >= 2:
            try:
                await self.nodes[0].broadcast_user_message("Resilience test message")
                await asyncio.sleep(2)
            except Exception as e:
                print(f"   Message broadcast failed: {e}")
                message_test_successful = False
        
        print(f"   Surviving nodes: {surviving_nodes}")
        print(f"   Message system functional: {message_test_successful}")
        
        self.results['cluster_resilience'] = {
            'surviving_nodes': surviving_nodes,
            'failed_nodes': failures_to_simulate,
            'message_system_functional': message_test_successful
        }
    
    async def run_benchmark(self):
        """运行完整的基准测试"""
        print("🚀 Starting Gossip Protocol Benchmark")
        print("=" * 50)
        
        try:
            await self.setup_cluster()
            
            await self.test_node_discovery()
            await self.test_message_propagation()
            await self.test_failure_detection()
            await self.test_cluster_resilience()
            
            print("\n" + "=" * 50)
            print("📊 BENCHMARK RESULTS SUMMARY")
            print("=" * 50)
            
            for test_name, results in self.results.items():
                print(f"\n{test_name.upper().replace('_', ' ')}:")
                for key, value in results.items():
                    if isinstance(value, float):
                        if 'rate' in key or 'time' in key:
                            if 'rate' in key:
                                print(f"  {key}: {value:.2%}")
                            else:
                                print(f"  {key}: {value:.3f}s")
                        else:
                            print(f"  {key}: {value:.2f}")
                    else:
                        print(f"  {key}: {value}")
            
            print("\n🎉 Benchmark completed successfully!")
            
        except Exception as e:
            print(f"❌ Benchmark failed: {e}")
            raise
        finally:
            await self.teardown_cluster()

async def main():
    import argparse
    
    parser = argparse.ArgumentParser(description="Gossip Protocol Benchmark")
    parser.add_argument("--nodes", type=int, default=5, help="Number of nodes in test cluster")
    
    args = parser.parse_args()
    
    if args.nodes < 2:
        print("❌ Error: Need at least 2 nodes for benchmarking")
        return
    
    benchmark = GossipBenchmark(args.nodes)
    await benchmark.run_benchmark()

if __name__ == "__main__":
    asyncio.run(main())