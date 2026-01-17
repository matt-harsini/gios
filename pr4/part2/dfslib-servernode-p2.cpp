#include <chrono>
#include <cstdio>
#include <dirent.h>
#include <errno.h>
#include <fstream>
#include <getopt.h>
#include <grpcpp/grpcpp.h>
#include <iostream>
#include <map>
#include <mutex>
#include <shared_mutex>
#include <string>
#include <sys/stat.h>
#include <thread>

#include "dfslib-servernode-p2.h"
#include "dfslib-shared-p2.h"
#include "proto-src/dfs-service.grpc.pb.h"
#include "proto-src/dfs-service.pb.h"
#include "src/dfslibx-call-data.h"
#include "src/dfslibx-service-runner.h"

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
// Change these "using" aliases to the specific
// message types you are using in your `dfs-service.proto` file
// to indicate a file request and a listing of files from the server
//
using FileRequestType = dfs_service::AsyncFileRequest;
using FileListResponseType = dfs_service::CallbackResponse;

extern dfs_log_level_e DFS_LOG_LEVEL;

//
// STUDENT INSTRUCTION:
//
// As with Part 1, the DFSServiceImpl is the implementation service for the rpc
// methods and message types you defined in your `dfs-service.proto` file.
//
// You may start with your Part 1 implementations of each service method.
//
// Elements to consider for Part 2:
//
// - How will you implement the write lock at the server level?
// - How will you keep track of which client has a write lock for a file?
//      - Note that we've provided a preset client_id in DFSClientNode that
//      generates
//        a client id for you. You can pass that to the server to identify the
//        current client.
// - How will you release the write lock?
// - How will you handle a store request for a client that doesn't have a write
// lock?
// - When matching files to determine similarity, you should use the
// `file_checksum` method we've provided.
//      - Both the client and server have a pre-made `crc_table` variable to
//      speed things up.
//      - Use the `file_checksum` method to compare two files, similar to the
//      following:
//
//          std::uint32_t server_crc = dfs_file_checksum(filepath,
//          &this->crc_table);
//
//      - Hint: as the crc checksum is a simple integer, you can pass it around
//      inside your message types.

class DFSServiceImpl final
    : public DFSService::WithAsyncMethod_CallbackList<DFSService::Service>,
      public DFSCallDataManager<FileRequestType, FileListResponseType> {

private:
  /** The runner service used to start the service and manage asynchronicity **/
  DFSServiceRunner<FileRequestType, FileListResponseType> runner;

  /** The mount path for the server **/
  std::string mount_path;

  /** Mutex for managing the queue requests **/
  std::mutex queue_mutex;

  /** The vector of queued tags used to manage asynchronous requests **/
  std::vector<QueueRequest<FileRequestType, FileListResponseType>> queued_tags;

  /**
   * Prepend the mount path to the filename.
   *
   * @param filepath
   * @return
   */
  const std::string WrapPath(const std::string &filepath) {
    return this->mount_path + filepath;
  }

  /** CRC Table kept in memory for faster calculations **/
  CRC::Table<std::uint32_t, 32> crc_table;

public:
  DFSServiceImpl(const std::string &mount_path,
                 const std::string &server_address, int num_async_threads)
      : mount_path(mount_path), crc_table(CRC::CRC_32()) {

    this->runner.SetService(this);
    this->runner.SetAddress(server_address);
    this->runner.SetNumThreads(num_async_threads);
    this->runner.SetQueuedRequestsCallback(
        [&] { this->ProcessQueuedRequests(); });
  }

  ~DFSServiceImpl() { this->runner.Shutdown(); }

  void Run() { this->runner.Run(); }

  /**
   * Request callback for asynchronous requests
   *
   * This method is called by the DFSCallData class during
   * an asynchronous request call from the client.
   *
   * Students should not need to adjust this.
   *
   * @param context
   * @param request
   * @param response
   * @param cq
   * @param tag
   */
  void RequestCallback(
      grpc::ServerContext *context, FileRequestType *request,
      grpc::ServerAsyncResponseWriter<FileListResponseType> *response,
      grpc::ServerCompletionQueue *cq, void *tag) {

    std::lock_guard<std::mutex> lock(queue_mutex);
    this->queued_tags.emplace_back(context, request, response, cq, tag);
  }

  /**
   * Process a callback request
   *
   * This method is called by the DFSCallData class when
   * a requested callback can be processed. You should use this method
   * to manage the CallbackList RPC call and respond as needed.
   *
   * See the STUDENT INSTRUCTION for more details.
   *
   * @param context
   * @param request
   * @param response
   */
  void ProcessCallback(ServerContext *context, FileRequestType *request,
                       FileListResponseType *response) override {

    //
    // STUDENT INSTRUCTION:
    //
    // You should add your code here to respond to any CallbackList requests
    // from a client. This function is called each time an asynchronous request
    // is made from the client.
    //
    // The client should receive a list of files or modifications that represent
    // the changes this service is aware of. The client will then need to make
    // the appropriate calls based on those changes.
    //
  }

  /**
   * Processes the queued requests in the queue thread
   */
  void ProcessQueuedRequests() {
    while (true) {

      //
      // STUDENT INSTRUCTION:
      //
      // You should add any synchronization mechanisms you may need here in
      // addition to the queue management. For example, modified files checks.
      //
      // Note: you will need to leave the basic queue structure as-is, but you
      // may add any additional code you feel is necessary.
      //

      // Guarded section for queue
      {
        dfs_log(LL_DEBUG2) << "Waiting for queue guard";
        std::lock_guard<std::mutex> lock(queue_mutex);

        for (QueueRequest<FileRequestType, FileListResponseType>
                 &queue_request : this->queued_tags) {
          this->RequestCallbackList(queue_request.context,
                                    queue_request.request,
                                    queue_request.response, queue_request.cq,
                                    queue_request.cq, queue_request.tag);
          queue_request.finished = true;
        }

        // any finished tags first
        this->queued_tags.erase(
            std::remove_if(
                this->queued_tags.begin(), this->queued_tags.end(),
                [](QueueRequest<FileRequestType, FileListResponseType>
                       &queue_request) { return queue_request.finished; }),
            this->queued_tags.end());
      }
    }
  }

  //
  // STUDENT INSTRUCTION:
  //
  // Add your additional code here, including
  // the implementations of your rpc protocol methods.
  //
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
// structure. You may add additional methods or change these slightly
// to add additional startup/shutdown routines inside, but be aware that
// the basic structure should stay the same as the testing environment
// will be expected this structure.
//
/**
 * The main server node constructor
 *
 * @param mount_path
 */
DFSServerNode::DFSServerNode(const std::string &server_address,
                             const std::string &mount_path,
                             int num_async_threads,
                             std::function<void()> callback)
    : server_address(server_address), mount_path(mount_path),
      num_async_threads(num_async_threads), grader_callback(callback) {}
/**
 * Server shutdown
 */
DFSServerNode::~DFSServerNode() noexcept {
  dfs_log(LL_SYSINFO) << "DFSServerNode shutting down";
}

/**
 * Start the DFSServerNode server
 */
void DFSServerNode::Start() {
  DFSServiceImpl service(this->mount_path, this->server_address,
                         this->num_async_threads);

  dfs_log(LL_SYSINFO) << "DFSServerNode server listening on "
                      << this->server_address;
  service.Run();
}

//
// STUDENT INSTRUCTION:
//
// Add your additional definitions here
//
