### basic

```
cd src/main

# 1. 清理环境
rm mr-out*
rm wc.so

# 2. 重新编译插件 (确保和 worker 编译参数一致，如果之前要把 -race 去掉这里也要去)
go build -race -buildmode=plugin ../mrapps/wc.go

# 3. 运行测试脚本
bash test-mr.sh
```

sometimes

```
# 1. 强制杀掉所有 Coordinator 和 Worker
killall mrcoordinator mrworker

# 2. 再次确认端口是否被释放 (如果没有任何输出，说明 1234 端口空闲了)
lsof -i :1234

# 3. 清理旧的输出文件
rm mr-out*
```

### advanced
MODE=BASIC（默认）：与课程 Hints 一致，共享目录直读 mr-X-Y，稳定通过 test-mr.sh。

MODE=ADV：多机 / 无共享盘。中间文件只在 Map 所在机器；Reduce 通过 worker↔worker RPC 拉取。失败有界重试后快速回退；epoch 防旧结果；Done 前做文件守门。

可选代理：COORD_PROXY=forward 时，Coordinator 仅做转发（不读盘）；COORD_PROXY=off（默认）则不代理。


```
ssh -i vockey.pem ec2-user@<your_public_ip>

go build -race -buildmode=plugin ../mrapps/wc.go

场景：双 AWS 实例部署 (内网互通)

Instance A (Coordinator + Worker 1) IP: 172.31.0.1

Bash

# 启动 Coordinator
go run mrcoordinator.go pg-*.txt

# 启动 Worker 1
export MODE=ADV
export DISTRIBUTED=true
export COORDINATOR_HOST=127.0.0.1
export WORKER_IP=172.31.0.1
go run mrworker.go wc.so
Instance B (Worker 2) IP: 172.31.0.2

Bash

# 启动 Worker 2
export MODE=ADV
export DISTRIBUTED=true
export COORDINATOR_HOST=172.31.0.1
export WORKER_IP=172.31.0.2
go run mrworker.go wc.so
```
