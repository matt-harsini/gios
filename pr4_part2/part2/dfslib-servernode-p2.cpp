#include "dfslib-servernode-p2.h"
#include "dfslib-shared-p2.h"
#include "proto-src/dfs-service.grpc.pb.h"
#include "src/dfslibx-call-data.h"
#include "src/dfslibx-service-runner.h"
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
using FileRequestType = dfs_service::CallbackRequest;
using FileListResponseType = dfs_service::CallbackResponse;

extern dfs_log_level_e DFS_LOG_LEVEL;

struct FileLock {
  std::recursive_mutex mx;
  std::string owner;
};

std::map<std::string, FileLock> mp;
std::mutex map_mutex;

std::map<std::string, std::chrono::time_point<std::chrono::system_clock>>
    tombstone;
std::mutex tombstone_mutex;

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
//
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
                       FileListResponseType *response) {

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

    DIR *dir = opendir(WrapPath("").c_str());
    struct dirent *entry;
    struct stat fileInfo;

    if (dir == nullptr) {
      std::cerr << "Failed to open directory: " << std::strerror(errno)
                << std::endl;
      return;
    }

    while ((entry = readdir(dir)) != nullptr) {
      std::string entry_name = entry->d_name;

      dfs_service::FileStatusResponse *file_status = response->add_response();

      if (entry_name == "." || entry_name == ".." ||
          entry_name == ".gitignore" || entry_name.empty()) {
        continue;
      }

      if (stat(WrapPath(entry_name).c_str(), &fileInfo) != 0) {
        perror("Stat");
        continue;
      }

      if (S_ISDIR(fileInfo.st_mode)) {
        continue;
      }

      // std::cout << "Server file name: " << entry_name << "\n";
      std::uint32_t checksum =
          dfs_file_checksum(WrapPath(entry_name), &this->crc_table);

      auto mtime = fileInfo.st_mtime;
      google::protobuf::int64 mtime_in_ms =
          static_cast<google::protobuf::int64>(mtime) * 1000;
      file_status->set_name(entry_name);
      file_status->set_modified_at(mtime_in_ms);
      file_status->set_file_size(fileInfo.st_size);
      file_status->set_deleted(false);
      file_status->set_checksum(checksum);
    }

    for (const auto &tombstone : tombstone) {
      dfs_service::FileStatusResponse *file_status = response->add_response();
      file_status->set_name(tombstone.first);
      auto duration = std::chrono::duration_cast<std::chrono::milliseconds>(
          tombstone.second.time_since_epoch());
      google::protobuf::int64 timestamp = duration.count();
      file_status->set_modified_at(timestamp);
      file_status->set_deleted(true);
    }
    closedir(dir);
    return;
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

  Status GetWriteLock(::grpc::ServerContext *context,
                      const ::dfs_service::WriteLockRequest *request,
                      ::dfs_service::WriteLockResponse *response) override {

    /** code implementation here **/
    std::string client_id = request->request();
    std::string req_filename = request->filename();
    auto deadline = context->deadline();

    // if filename key does not exist in map, client may have created the file

    std::cout << "Req_filename: " << req_filename << "\n"
              << "Client id: " << client_id << "\n";

    if (mp.find(req_filename) == mp.end()) {
      map_mutex.lock();
      mp[req_filename];
      mp[req_filename].owner = client_id;
      map_mutex.unlock();
      return Status::OK;
    }

    // for (auto &entry : mp) {
    //   std::string filename = entry.first;
    //   FileLock &fileLock = entry.second;

    //   std::cout << "Filename: " << filename << "\n";

    if (std::chrono::system_clock::now() > deadline) {
      response->set_response("Deadline exceeded");
      return Status(grpc::DEADLINE_EXCEEDED, "Deadline exceeded");
    }

    //   if (fileLock.owner.empty() && filename == req_filename) {
    //     map_mutex.lock();
    //     fileLock.owner = client_id;
    //     map_mutex.unlock();
    //     response->set_response("Ok");
    //     return Status::OK;
    //   } else if (fileLock.owner == client_id && filename == req_filename) {
    //     response->set_response("Ok");
    //     return Status::OK;
    //   } else {
    //     response->set_response("Resource Exhausted");
    //     return Status(grpc::RESOURCE_EXHAUSTED, "Mutex currently owned.");
    //   }
    // }

    if (mp[req_filename].owner.empty()) {
      map_mutex.lock();
      mp[req_filename].owner = client_id;
      map_mutex.unlock();
      response->set_response("Ok");
      return Status::OK;
    } else if (mp[req_filename].owner == client_id) {
      response->set_response("Ok");
      return Status::OK;
    } else {
      response->set_response("Resource exhausted");
      return Status(grpc::RESOURCE_EXHAUSTED, "Mutex currently owned.");
    }

    response->set_response("Cancelled");
    return Status::CANCELLED;
  }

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
    response->set_name(filename);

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
        std::cout << "Filename received: " << filename << std::endl;

        outFile.open(WrapPath(filename), std::ios::binary);
        if (!outFile.is_open()) {
          std::cerr << "Error: Failed to open file for writing: "
                    << WrapPath(filename) << std::endl;

          response->set_response("Failed to open file for writing.");
          return Status::CANCELLED;
        }

        std::cout << "File opened successfully: " << WrapPath(filename)
                  << std::endl;
      }

      try {
        mp[filename].mx.lock();
      } catch (const std::exception &e) {
        std::cerr << "Error: Failed to acquire lock for file: " << filename
                  << ". Exception: " << e.what() << std::endl;

        response->set_response("Failed to acquire lock for file.");
        return Status(grpc::RESOURCE_EXHAUSTED, "Resource exhausted");
      }

      try {
        outFile.write(request.content().data(), request.content().size());
        if (!outFile.good()) {
          std::cerr << "Error: Write to file failed for: " << filename
                    << std::endl;

          mp[filename].mx.unlock(); // Ensure mutex is unlocked on failure
          response->set_response("File write operation failed.");
          return Status::CANCELLED;
        }
      } catch (const std::exception &e) {
        std::cerr << "Error: Exception occurred while writing to file: "
                  << filename << ". Exception: " << e.what() << std::endl;

        mp[filename].mx.unlock(); // Ensure mutex is unlocked on exception
        response->set_response("File write operation threw an exception.");
        return Status::CANCELLED;
      }

      mp[filename].mx.unlock();
    }

    if (!outFile) {
      std::cerr << "Error: Final check failed, file stream is in a bad state: "
                << filename << std::endl;
      response->set_response("File stream error occurred.");
      return Status::CANCELLED;
    }

    outFile.close();
    if (!outFile.good()) {
      std::cerr << "Error: File close operation failed for: " << filename
                << std::endl;
      response->set_response("Failed to finalize file write operation.");
      return Status::CANCELLED;
    }

    std::cout << "File stored successfully: " << filename << std::endl;
    response->set_response("File stored successfully: " + filename);

    map_mutex.lock();
    mp[filename].owner = "";
    map_mutex.unlock();

    return Status::OK;
  };

  Status FetchFile(
      ::grpc::ServerContext *context,
      const ::dfs_service::FetchFileRequest *request,
      ::grpc::ServerWriter<::dfs_service::FetchFileResponse> *writer) override {
    std::string filename = request->request();
    std::string full_path = WrapPath(filename);
    std::ifstream inFile(full_path, std::ios::binary);
    dfs_service::FetchFileResponse response;
    auto deadline = context->deadline();

    if (!inFile.is_open()) {
      std::cerr << "Error: Failed to open file for reading: " << full_path
                << std::endl;
      return Status(grpc::NOT_FOUND, "File not found or inaccessible");
    }
    std::cout << "File opened successfully for fetching: " << full_path
              << std::endl;

    char buffer[1024];

    while (true) {
      if (std::chrono::system_clock::now() > deadline) {
        std::cerr << "Error: Deadline exceeded while fetching file: "
                  << filename << std::endl;
        response.set_response("Deadline exceeded while fetching the file.");
        inFile.close();
        return Status(grpc::DEADLINE_EXCEEDED, "Deadline exceeded");
      }

      try {
        inFile.read(buffer, sizeof(buffer));
        if (inFile.gcount() == 0) {
          break; 
        }
      } catch (const std::exception &e) {
        std::cerr << "Error: Exception occurred while reading file: "
                  << filename << ". Exception: " << e.what() << std::endl;
        inFile.close();
        return Status(grpc::CANCELLED, "File read operation failed");
      }

      try {
        response.set_content(std::string(buffer, inFile.gcount()));
        if (!writer->Write(response)) {
          std::cerr << "Error: Client disconnected while sending file: "
                    << filename << std::endl;
          inFile.close();
          return Status(grpc::CANCELLED, "Client disconnected");
        }
      } catch (const std::exception &e) {
        std::cerr
            << "Error: Exception occurred while writing response for file: "
            << filename << ". Exception: " << e.what() << std::endl;
        inFile.close();
        return Status(grpc::CANCELLED, "File write operation failed");
      }
    }

    inFile.close();
    if (!inFile.good()) {
      std::cerr << "Error: File stream in a bad state after closing: "
                << filename << std::endl;
      return Status(grpc::CANCELLED, "File stream error occurred during close");
    }
    std::cout << "File closed successfully: " << full_path << std::endl;

    response.set_response("File fetch success: " + filename);
    std::cout << "File fetched successfully: " << filename << std::endl;
    return Status::OK;
  };

  Status DeleteFile(::grpc::ServerContext *context,
                    const ::dfs_service::DeleteFileRequest *request,
                    ::dfs_service::DeleteFileResponse *response) override {
    std::string filename = request->request();

    std::cout << "Filename: " << filename << "\n";

    mp[filename].mx.lock();
    if (std::remove(WrapPath(filename).c_str()) == 0) {
      mp[filename].mx.unlock();
      map_mutex.lock();
      mp.erase(filename);
      map_mutex.unlock();
      response->set_response("File deleted successfully.");
      return grpc::Status::OK;
    } else {
      mp[filename].mx.unlock();
      map_mutex.lock();
      mp[filename].owner = "";
      map_mutex.unlock();
      printf("File: %s\n", WrapPath(filename).c_str());
      return grpc::Status(grpc::StatusCode::NOT_FOUND, "File not found.");
    }

    mp[filename].mx.unlock();
    map_mutex.lock();
    mp[filename].owner = "";
    map_mutex.unlock();

    tombstone[filename] = std::chrono::system_clock::now();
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

    while ((entry = readdir(dir)) != nullptr) {
      if (std::chrono::system_clock::now() > deadline) {
        response->set_response("Deadline exceeded while fetching the file.");
        closedir(dir);
        return Status(grpc::DEADLINE_EXCEEDED, "Deadline exceeded");
      }

      std::string entry_name = entry->d_name;

      dfs_service::FileStatusResponse *file_info = response->add_files();

      if (entry_name == "." || entry_name == ".." ||
          entry_name == ".gitignore" || entry_name.empty()) {
        continue;
      }

      if (stat(WrapPath(entry_name).c_str(), &fileInfo) != 0) {
        perror("Stat");
        continue;
      }

      if (S_ISDIR(fileInfo.st_mode)) {
        continue;
      }

      auto mtime = fileInfo.st_mtime;
      file_info->set_name(entry_name);
      file_info->set_modified_at(mtime);
    }

    closedir(dir);
    return Status::OK;
  };

  Status CheckFileExists(::grpc::ServerContext *context,
                         const ::dfs_service::CheckFileRequest *request,
                         ::dfs_service::CheckFileResponse *response) override {

    std::string filename = request->request();
    uint32_t client_checksum = request->checksum();

    std::cout << "Filename on server: " << filename << "\n";

    std::uint32_t server_checksum =
        dfs_file_checksum(WrapPath(filename), &this->crc_table);

    std::cout << "Checksum on server: " << server_checksum << "\n";

    if (client_checksum == server_checksum) {
      return Status(grpc::ALREADY_EXISTS, "Already exists");
    }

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

  DIR *dir = opendir(this->mount_path.c_str());

  if (dir == nullptr) {
    std::cerr << "Could not open directory: " << this->mount_path << std::endl;
    return;
  }

  struct dirent *entry;

  while ((entry = readdir(dir)) != nullptr) {
    std::string entry_name = entry->d_name;

    if (entry_name == "." || entry_name == ".." || entry_name == ".gitignore" ||
        entry_name.empty()) {
      continue;
    }

    if (entry->d_type == DT_REG) {
      mp[entry_name];
      mp[entry_name].owner = "";
    }
  }

  for (auto &entry : mp) {
    std::cout << "entry.first: " << entry.first
              << " entry.second: " << entry.second.owner << "\n";
  }

  closedir(dir);

  dfs_log(LL_SYSINFO) << "DFSServerNode server listening on "
                      << this->server_address;
  service.Run();
}

//
// STUDENT INSTRUCTION:
//
// Add your additional definitions here
//
