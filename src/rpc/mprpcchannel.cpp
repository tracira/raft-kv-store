#include "mprpcchannel.h"
#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>
#include <cerrno>
#include <string>
#include "mprpccontroller.h"
#include "rpcheader.pb.h"
#include "util.h"

/*
request:  length(4 bytes) + header_size(varint) + header{service_name, method_name, args_size} + args
response: length(4 bytes) + response
Lengths are in network byte order.
*/

namespace {
constexpr uint32_t kMaxFrameBytes = 64 * 1024 * 1024;
constexpr int kSocketTimeoutSeconds = 2;  // longer than CONSENSUS_TIMEOUT

bool sendAll(int fd, const std::string& data) {
  size_t sent = 0;
  while (sent < data.size()) {
    ssize_t n = send(fd, data.data() + sent, data.size() - sent, MSG_NOSIGNAL);
    if (n < 0 && errno == EINTR) continue;
    if (n <= 0) return false;
    sent += n;
  }
  return true;
}

bool recvAll(int fd, char* buf, size_t size) {
  size_t received = 0;
  while (received < size) {
    ssize_t n = recv(fd, buf + received, size - received, 0);
    if (n < 0 && errno == EINTR) continue;
    if (n <= 0) return false;  // closed, timed out or failed
    received += n;
  }
  return true;
}
}  // namespace

// 所有通过stub代理对象调用的rpc方法，都会走到这里了，
// 统一通过rpcChannel来调用方法
// 统一做rpc方法调用的数据数据序列化和网络发送
void MprpcChannel::CallMethod(const google::protobuf::MethodDescriptor* method,
                              google::protobuf::RpcController* controller, const google::protobuf::Message* request,
                              google::protobuf::Message* response, google::protobuf::Closure* done) {
  std::string args_str;
  if (!request->SerializeToString(&args_str)) {
    controller->SetFailed("serialize request error!");
    return;
  }
  RPC::RpcHeader rpcHeader;
  rpcHeader.set_service_name(method->service()->name());
  rpcHeader.set_method_name(method->name());
  rpcHeader.set_args_size(args_str.size());

  std::string rpc_header_str;
  if (!rpcHeader.SerializeToString(&rpc_header_str)) {
    controller->SetFailed("serialize rpc header error!");
    return;
  }

  std::string body;
  {
    google::protobuf::io::StringOutputStream string_output(&body);
    google::protobuf::io::CodedOutputStream coded_output(&string_output);
    coded_output.WriteVarint32(static_cast<uint32_t>(rpc_header_str.size()));
    coded_output.WriteString(rpc_header_str);
  }
  body += args_str;

  const uint32_t length = htonl(static_cast<uint32_t>(body.size()));
  std::string frame(reinterpret_cast<const char*>(&length), sizeof(length));
  frame += body;

  std::lock_guard<std::mutex> lock(m_mutex);
  auto fail = [this, controller](const std::string& reason) {
    if (m_clientFd != -1) {
      close(m_clientFd);
      m_clientFd = -1;
    }
    controller->SetFailed(reason);
  };

  std::string errMsg;
  if (m_clientFd == -1 && !newConnect(m_ip.c_str(), m_port, &errMsg)) {
    fail(errMsg);
    return;
  }
  // A send failure usually means the old connection died: reconnect once.
  if (!sendAll(m_clientFd, frame)) {
    close(m_clientFd);
    m_clientFd = -1;
    if (!newConnect(m_ip.c_str(), m_port, &errMsg) || !sendAll(m_clientFd, frame)) {
      fail("send error");
      return;
    }
  }

  uint32_t replyLength = 0;
  if (!recvAll(m_clientFd, reinterpret_cast<char*>(&replyLength), sizeof(replyLength))) {
    fail("recv error");
    return;
  }
  replyLength = ntohl(replyLength);
  if (replyLength > kMaxFrameBytes) {
    fail("reply too large");
    return;
  }
  std::string reply(replyLength, '\0');
  if (replyLength > 0 && !recvAll(m_clientFd, &reply[0], reply.size())) {
    fail("recv error");
    return;
  }
  if (!response->ParseFromString(reply)) {
    fail("parse error");
  }
}

bool MprpcChannel::newConnect(const char* ip, uint16_t port, string* errMsg) {
  int clientfd = socket(AF_INET, SOCK_STREAM, 0);
  if (-1 == clientfd) {
    char errtxt[512] = {0};
    sprintf(errtxt, "create socket error! errno:%d", errno);
    m_clientFd = -1;
    *errMsg = errtxt;
    return false;
  }

  // Never block forever on an unreachable peer. On Linux the send timeout also bounds connect().
  timeval timeout{kSocketTimeoutSeconds, 0};
  setsockopt(clientfd, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout));
  setsockopt(clientfd, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof(timeout));

  struct sockaddr_in server_addr;
  server_addr.sin_family = AF_INET;
  server_addr.sin_port = htons(port);
  server_addr.sin_addr.s_addr = inet_addr(ip);
  // 连接rpc服务节点
  if (-1 == connect(clientfd, (struct sockaddr*)&server_addr, sizeof(server_addr))) {
    close(clientfd);
    char errtxt[512] = {0};
    sprintf(errtxt, "connect fail! errno:%d", errno);
    m_clientFd = -1;
    *errMsg = errtxt;
    return false;
  }
  m_clientFd = clientfd;
  return true;
}

MprpcChannel::MprpcChannel(string ip, short port, bool connectNow) : m_ip(ip), m_port(port), m_clientFd(-1) {
  // 使用tcp编程，完成rpc方法的远程调用，使用的是短连接，因此每次都要重新连接上去，待改成长连接。
  // 没有连接或者连接已经断开，那么就要重新连接呢,会一直不断地重试
  // 读取配置文件rpcserver的信息
  // std::string ip = MprpcApplication::GetInstance().GetConfig().Load("rpcserverip");
  // uint16_t port = atoi(MprpcApplication::GetInstance().GetConfig().Load("rpcserverport").c_str());
  // rpc调用方想调用service_name的method_name服务，需要查询zk上该服务所在的host信息
  //  /UserServiceRpc/Login
  if (!connectNow) {
    return;
  }  //可以允许延迟连接
  std::string errMsg;
  auto rt = newConnect(ip.c_str(), port, &errMsg);
  int tryCount = 3;
  while (!rt && tryCount--) {
    std::cout << errMsg << std::endl;
    rt = newConnect(ip.c_str(), port, &errMsg);
  }
}