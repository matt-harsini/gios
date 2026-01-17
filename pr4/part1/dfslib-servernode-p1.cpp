#include <chrono>
#include <cstddef>
#include <cstdio>
#include <dirent.h>
#include <errno.h>
#include <fstream>
#include <getopt.h>
#include <grpcpp/grpcpp.h>
#include <grpcpp/impl/codegen/status_code_enum.h>
#include <iostream>
#include <map>
#include <string>
#include <sys/stat.h>
#include <thread>

#include "dfslib-servernode-p1.h"
#include "dfslib-shared-p1.h"
#include "proto-src/dfs-service.grpc.pb.h"
#include "proto-src/dfs-service.pb.h"
#include "src/dfs-utils.h"

using grpc::Server;
using grpc::ServerBuilder;
using grpc::ServerContext;
using grpc::ServerReader;
using grpc::ServerWriter;
using grpc::Status;
using grpc::StatusCode;

using dfs_service::DFSService;

//
// STUDENT INSTRUCTION:
//
// DFSServiceImpl is the implementation service for the rpc methods
// and message types you defined in the `dfs-service.proto` file.
//
// You should add your definition overrides here for the specific
// methods that you created for your GRPC service protocol. The
// gRPC tutorial described in the readme is a good place to get started
// when trying to understand how to implement this class.
//
// The method signatures generated can be found in
// `proto-src/dfs-service.grpc.pb.h` file.
//
// Look for the following section:
//
//      class Service : public ::grpc::Service {
//
// The methods returning grpc::Status are the methods you'll want to override.
//
// In C++, you'll want to use the `override` directive as well. For example,
// if you have a service method named MyMethod that takes a MyMessageType
// and a ServerWriter, you'll want to override it similar to the following:
//
//      Status MyMethod(ServerContext* context,
//                      const MyMessageType* request,
//                      ServerWriter<MySegmentType> *writer) override {
//
//          /** code implementation here **/
//      }
//
class DFSServiceImpl final : public DFSService::Service {

private:
  /** The mount path for the server **/
  std::string mount_path;

  /**
   * Prepend the mount path to the filename.
   *
   * @param filepath
   * @return
   */
  const std::string WrapPath(const std::string &filepath) {
    return this->mount_path + filepath;
  }

public:
  DFSServiceImpl(const std::string &mount_path) : mount_path(mount_path) {}

  ~DFSServiceImpl() {}

  Status GetStatus(::grpc::ServerContext *context,
                   const ::dfs_service::FileStatusRequest *request,
                   ::dfs_service::FileStatusResponse *response) override {

    /** code implementation here **/
    std::string filename = request->request();
    struct stat fileInfo;

    if (stat(WrapPath(filename).c_str(), &fileInfo) != 0) {
      perror("Stat");
      if (errno == 2) {
        return Status(grpc::NOT_FOUND, "File not found.");
      }
      return Status::CANCELLED;
    }

    auto mtime = fileInfo.st_mtime;
    response->set_modified_at(mtime);
    response->set_file_size(fileInfo.st_size);
    response->set_response(filename);

    return Status::OK;
  }

  Status
  StoreFile(::grpc::ServerContext *context,
            ::grpc::ServerReader<::dfs_service::StoreFileRequest> *reader,
            ::dfs_service::StoreFileResponse *response) override {
    std::ofstream outFile;
    std::string filename;

    dfs_service::StoreFileRequest request;
    auto deadline = context->deadline();

    while (reader->Read(&request)) {
      if (std::chrono::system_clock::now() > deadline) {
        response->set_response("Deadline exceeded while storing the file.");
        return Status(grpc::DEADLINE_EXCEEDED, "Deadline exceeded");
      }

      if (filename.empty()) {
        filename = request.request();
        outFile.open(WrapPath(filename), std::ios::binary);
        if (!outFile.is_open()) {
          response->set_response("Failed to open file.");
          return Status::CANCELLED;
        }
      }

      outFile.write(request.content().data(), request.content().size());
    }

    outFile.close();
    response->set_response("File stored successfully: " + filename);
    return Status::OK;
  };

  Status FetchFile(
      ::grpc::ServerContext *context,
      const ::dfs_service::FetchFileRequest *request,
      ::grpc::ServerWriter<::dfs_service::FetchFileResponse> *writer) override {
    std::string filename = request->request();
    std::ifstream inFile(WrapPath(filename), std::ios::binary);
    dfs_service::FetchFileResponse response;
    auto deadline = context->deadline();

    if (!inFile.is_open()) {
      std::cerr << "File not found: " << filename << std::endl;
      return Status(grpc::NOT_FOUND, "File not found");
    }

    char buffer[1024];

    while (inFile.read(buffer, sizeof(buffer))) {
      if (std::chrono::system_clock::now() > deadline) {
        response.set_response("Deadline exceeded while fetching the file.");
        return Status(grpc::DEADLINE_EXCEEDED, "Deadline exceeded");
      }

      response.set_content(std::string(buffer, inFile.gcount()));
      if (!writer->Write(response)) {
        std::cerr << "Client disconnected while sending file: " << filename
                  << std::endl;
        return Status::CANCELLED;
      }
    }

    if (inFile.gcount() > 0) {
      response.set_content(std::string(buffer, inFile.gcount()));
      writer->Write(response);
    }

    inFile.close();

    response.set_response("File fetch success: " + filename);
    return Status::OK;
  };

  Status DeleteFile(::grpc::ServerContext *context,
                    const ::dfs_service::DeleteFileRequest *request,
                    ::dfs_service::DeleteFileResponse *response) override {
    std::string filename = request->request();

    if (std::remove(WrapPath(filename).c_str()) == 0) {
      response->set_response("File deleted successfully.");
      return grpc::Status::OK;
    } else {
      printf("File: %s\n", WrapPath(filename).c_str());
      return grpc::Status(grpc::StatusCode::NOT_FOUND, "File not found.");
    }

    return Status::OK;
  };

  Status ListFiles(::grpc::ServerContext *context,
                   const ::dfs_service::ListFilesRequest *request,
                   ::dfs_service::ListFilesResponse *response) override {
    auto deadline = context->deadline();
    struct stat fileInfo;
    struct dirent *entry;

    DIR *dir = opendir(WrapPath("").c_str());

    if (dir == nullptr) {
      std::cerr << "Failed to open directory: " << std::strerror(errno)
                << std::endl;
      return Status::CANCELLED;
    }

    // printf("Path: %s\n", WrapPath("").c_str());

    while ((entry = readdir(dir)) != nullptr) {
      if (std::chrono::system_clock::now() > deadline) {
        response->set_response("Deadline exceeded while fetching the file.");
        closedir(dir);
        return Status(grpc::DEADLINE_EXCEEDED, "Deadline exceeded");
      }

      std::string entry_name = entry->d_name;

      dfs_service::FileInfo *file_info = response->add_files();

      if (entry_name.empty()) {
        std::cerr << "Empty entry name encountered!" << std::endl;
        continue;
      }

      if (entry_name == "." || entry_name == ".." ||
          entry_name == ".gitignore") {
        continue;
      }

      if (stat(WrapPath(entry_name).c_str(), &fileInfo) != 0) {
        perror("Stat");
        continue;
      }

      if (S_ISDIR(fileInfo.st_mode)) {
        continue;
      }

      printf("Entry name: %s\n", entry_name.c_str());
      auto mtime = fileInfo.st_mtime;
      file_info->set_name(entry_name);
      file_info->set_modified_at(mtime);
    }

    closedir(dir);
    return Status::OK;
  };
};

//
// STUDENT INSTRUCTION:
//
// The following three methods are part of the basic DFSServerNode
// structure. You may add additional methods or change these slightly,
// but be aware that the testing environment is expecting these three
// methods as-is.
//
/**
 * The main server node constructor
 *
 * @param server_address
 * @param mount_path
 */
DFSServerNode::DFSServerNode(const std::string &server_address,
                             const std::string &mount_path,
                             std::function<void()> callback)
    : server_address(server_address), mount_path(mount_path),
      grader_callback(callback) {}

/**
 * Server shutdown
 */
DFSServerNode::~DFSServerNode() noexcept {
  dfs_log(LL_SYSINFO) << "DFSServerNode shutting down";
  this->server->Shutdown();
}

/** Server start **/
void DFSServerNode::Start() {
  DFSServiceImpl service(this->mount_path);
  ServerBuilder builder;
  builder.AddListeningPort(this->server_address,
                           grpc::InsecureServerCredentials());
  builder.RegisterService(&service);
  this->server = builder.BuildAndStart();
  dfs_log(LL_SYSINFO) << "DFSServerNode server listening on "
                      << this->server_address;
  this->server->Wait();
}

//
// STUDENT INSTRUCTION:
//
// Add your additional DFSServerNode definitions here
//
