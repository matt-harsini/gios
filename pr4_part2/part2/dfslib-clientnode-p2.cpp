// clang-format off
#include <dirent.h>
#include <grpcpp/impl/codegen/status_code_enum.h>
#include <regex>
#include <mutex>
#include <vector>
#include <string>
#include <thread>
#include <cstdio>
#include <chrono>
#include <errno.h>
#include <csignal>
#include <iostream>
#include <sstream>
#include <fstream>
#include <iomanip>
#include <getopt.h>
#include <unistd.h>
#include <limits.h>
#include <sys/inotify.h>
#include <grpcpp/grpcpp.h>
#include <utime.h>
#include "proto-src/dfs-service.pb.h"
#include "src/dfs-utils.h"
#include "src/dfslibx-clientnode-p2.h"
#include "dfslib-shared-p2.h"
#include "dfslib-clientnode-p2.h"
#include "proto-src/dfs-service.grpc.pb.h"
// clang-format on

using grpc::Channel;
using grpc::ClientContext;
using grpc::ClientReader;
using grpc::ClientWriter;
using grpc::Status;
using grpc::StatusCode;

extern dfs_log_level_e DFS_LOG_LEVEL;

std::mutex m;

//
// STUDENT INSTRUCTION:
//
// Change these "using" aliases to the specific
// message types you are using to indicate
// a file request and a listing of files from the server.
//
using FileRequestType = dfs_service::CallbackRequest;
using FileListResponseType = dfs_service::CallbackResponse;

DFSClientNodeP2::DFSClientNodeP2() : DFSClientNode() {}
DFSClientNodeP2::~DFSClientNodeP2() {}

grpc::StatusCode
DFSClientNodeP2::RequestWriteAccess(const std::string &filename) {
  //
  // STUDENT INSTRUCTION:
  //
  // Add your request to obtain a write lock here when trying to store a file.
  // This method should request a write lock for the given file at the server,
  // so that the current client becomes the sole creator/writer. If the server
  // responds with a RESOURCE_EXHAUSTED response, the client should cancel
  // the current file storage
  //
  // The StatusCode response should be:
  //
  // OK - if all went well
  // StatusCode::DEADLINE_EXCEEDED - if the deadline timeout occurs
  // StatusCode::RESOURCE_EXHAUSTED - if a write lock cannot be obtained
  // StatusCode::CANCELLED otherwise
  //
  //
  ClientContext context;
  dfs_service::WriteLockRequest request;
  dfs_service::WriteLockResponse response;
  std::string client_id;

  client_id = ClientId();

  request.set_request(client_id);
  request.set_filename(filename);

  context.set_deadline(std::chrono::system_clock::now() +
                       std::chrono::milliseconds(this->deadline_timeout));

  auto status = this->service_stub->GetWriteLock(&context, request, &response);

  if (status.ok()) {
    // std::cout << "Server response: " << response.response() << std::endl;
    return StatusCode::OK;
  } else {
    if (status.error_code() == StatusCode::DEADLINE_EXCEEDED) {
      return StatusCode::DEADLINE_EXCEEDED;
    } else if (status.error_code() == StatusCode::RESOURCE_EXHAUSTED) {
      return StatusCode::RESOURCE_EXHAUSTED;
    }
    return StatusCode::CANCELLED;
  }

  return StatusCode::OK;
}

grpc::StatusCode DFSClientNodeP2::Store(const std::string &filename) {

  //
  // STUDENT INSTRUCTION:
  //
  // Add your request to store a file here. Refer to the Part 1
  // student instruction for details on the basics.
  //
  // You can start with your Part 1 implementation. However, you will
  // need to adjust this method to recognize when a file trying to be
  // stored is the same on the server (i.e. the ALREADY_EXISTS gRPC response).
  //
  // You will also need to add a request for a write lock before attempting to
  // store.
  //
  // If the write lock request fails, you should return a status of
  // RESOURCE_EXHAUSTED and cancel the current operation.
  //
  // The StatusCode response should be:
  //
  // StatusCode::OK - if all went well
  // StatusCode::DEADLINE_EXCEEDED - if the deadline timeout occurs
  // StatusCode::ALREADY_EXISTS - if the local cached file has not changed from
  // the server version StatusCode::RESOURCE_EXHAUSTED - if a write lock cannot
  // be obtained StatusCode::CANCELLED otherwise
  //
  //
  ClientContext context;
  dfs_service::StoreFileRequest request;
  dfs_service::StoreFileResponse response;

  ClientContext checkfile;
  dfs_service::CheckFileRequest check_file_request;
  dfs_service::CheckFileResponse check_file_response;
  // std::cout << "Store called with filename: " << filename << "\n";
  std::ifstream inFile(MountPath() + filename, std::ios::binary);

  if (!inFile.is_open()) {
    return StatusCode::NOT_FOUND;
  }

  std::uint32_t checksum =
      dfs_file_checksum(WrapPath(filename), &this->crc_table);

  std::cout << "Checksum in client store: " << checksum << "\n";

  check_file_request.set_checksum(checksum);
  check_file_request.set_request(filename);

  Status check_file_status = this->service_stub->CheckFileExists(
      &checkfile, check_file_request, &check_file_response);

  if (check_file_status.error_code() == StatusCode::ALREADY_EXISTS) {
    return StatusCode::ALREADY_EXISTS;
  }

  StatusCode lock_status = this->RequestWriteAccess(filename);

  if (lock_status == StatusCode::DEADLINE_EXCEEDED ||
      lock_status == StatusCode::RESOURCE_EXHAUSTED ||
      lock_status == StatusCode::CANCELLED) {
    std::cout << "Lock status failed: " << lock_status << "\n";

    return lock_status;
  }

  std::cout << "Lock error code: " << lock_status << "\n";

  request.set_request(filename);
  request.set_checksum(checksum);

  context.set_deadline(std::chrono::system_clock::now() +
                       std::chrono::milliseconds(this->deadline_timeout));

  auto writer = this->service_stub->StoreFile(&context, &response);

  char buffer[1024];

  while (inFile.read(buffer, sizeof(buffer))) {
    request.set_content(std::string(buffer, inFile.gcount()));
    writer->Write(request);
  }

  if (inFile.gcount() > 0) {
    request.set_content(std::string(buffer, inFile.gcount()));
    writer->Write(request);
  }

  writer->WritesDone();
  Status status = writer->Finish();
  std::cout << "Server response: " << response.response() << std::endl;
  std::cout << "Status code: " << status.error_code() << "\n";

  if (status.ok()) {
    return StatusCode::OK;
  } else {
    if (status.error_code() == StatusCode::DEADLINE_EXCEEDED) {
      return StatusCode::DEADLINE_EXCEEDED;
    } else if (status.error_code() == StatusCode::NOT_FOUND) {
      return StatusCode::NOT_FOUND;
    }
    return StatusCode::CANCELLED;
  }
}

grpc::StatusCode DFSClientNodeP2::Fetch(const std::string &filename) {

  //
  // STUDENT INSTRUCTION:
  //
  // Add your request to fetch a file here. Refer to the Part 1
  // student instruction for details on the basics.
  //
  // You can start with your Part 1 implementation. However, you will
  // need to adjust this method to recognize when a file trying to be
  // fetched is the same on the client (i.e. the files do not differ
  // between the client and server and a fetch would be unnecessary.
  //
  // The StatusCode response should be:
  //
  // OK - if all went well
  // DEADLINE_EXCEEDED - if the deadline timeout occurs
  // NOT_FOUND - if the file cannot be found on the server
  // ALREADY_EXISTS - if the local cached file has not changed from the server
  // version CANCELLED otherwise
  //
  // Hint: You may want to match the mtime on local files to the server's mtime
  //

  ClientContext context;
  dfs_service::FetchFileRequest request;
  dfs_service::FetchFileResponse response;

  ClientContext checkfile;
  dfs_service::CheckFileRequest check_file_request;
  dfs_service::CheckFileResponse check_file_response;

  std::ofstream outFile(MountPath() + filename, std::ios::binary);

  if (!outFile.is_open()) {
    return StatusCode::NOT_FOUND;
  }

  std::uint32_t checksum =
      dfs_file_checksum(WrapPath(filename), &this->crc_table);

  std::cout << "Checksum in client fetch: " << checksum << "\n";

  check_file_request.set_checksum(checksum);
  check_file_request.set_request(filename);

  Status check_file_status = this->service_stub->CheckFileExists(
      &checkfile, check_file_request, &check_file_response);

  if (check_file_status.error_code() == StatusCode::ALREADY_EXISTS) {
    return StatusCode::ALREADY_EXISTS;
  }

  request.set_request(filename);
  request.set_checksum(checksum);

  context.set_deadline(std::chrono::system_clock::now() +
                       std::chrono::milliseconds(this->deadline_timeout));

  auto reader = this->service_stub->FetchFile(&context, request);

  while (reader->Read(&response)) {
    outFile.write(response.content().data(), response.content().size());
  }

  outFile.close();
  Status status = reader->Finish();
  std::cout << "Server response: " << response.response() << std::endl;

  if (status.ok()) {
    return StatusCode::OK;
  } else {
    if (status.error_code() == StatusCode::DEADLINE_EXCEEDED) {
      return StatusCode::DEADLINE_EXCEEDED;
    } else if (status.error_code() == StatusCode::NOT_FOUND) {
      return StatusCode::NOT_FOUND;
    } else if (status.error_code() == StatusCode::ALREADY_EXISTS) {
      return StatusCode::ALREADY_EXISTS;
    }
    return StatusCode::CANCELLED;
  }
}

grpc::StatusCode DFSClientNodeP2::Delete(const std::string &filename) {

  //
  // STUDENT INSTRUCTION:
  //
  // Add your request to delete a file here. Refer to the Part 1
  // student instruction for details on the basics.
  //
  // You will also need to add a request for a write lock before attempting to
  // delete.
  //
  // If the write lock request fails, you should return a status of
  // RESOURCE_EXHAUSTED and cancel the current operation.
  //
  // The StatusCode response should be:
  //
  // StatusCode::OK - if all went well
  // StatusCode::DEADLINE_EXCEEDED - if the deadline timeout occurs
  // StatusCode::RESOURCE_EXHAUSTED - if a write lock cannot be obtained
  // StatusCode::CANCELLED otherwise
  //
  //
  ClientContext context;
  dfs_service::DeleteFileRequest request;
  dfs_service::DeleteFileResponse response;

  StatusCode lock_status = this->RequestWriteAccess(filename);

  if (lock_status == StatusCode::DEADLINE_EXCEEDED ||
      lock_status == StatusCode::RESOURCE_EXHAUSTED ||
      lock_status == StatusCode::CANCELLED) {
    return lock_status;
  }

  request.set_request(filename);

  context.set_deadline(std::chrono::system_clock::now() +
                       std::chrono::milliseconds(this->deadline_timeout));

  auto status = this->service_stub->DeleteFile(&context, request, &response);

  if (status.ok()) {
    std::cout << "File deleted successfully: " << response.response()
              << std::endl;
    return StatusCode::OK;
  } else {
    std::cerr << "Error deleting file: " << status.error_message() << std::endl;
    return StatusCode::CANCELLED;
  }
}

grpc::StatusCode DFSClientNodeP2::List(std::map<std::string, int> *file_map,
                                       bool display) {

  //
  // STUDENT INSTRUCTION:
  //
  // Add your request to list files here. Refer to the Part 1
  // student instruction for details on the basics.
  //
  // You can start with your Part 1 implementation and add any additional
  // listing details that would be useful to your solution to the list response.
  //
  // The StatusCode response should be:
  //
  // StatusCode::OK - if all went well
  // StatusCode::DEADLINE_EXCEEDED - if the deadline timeout occurs
  // StatusCode::CANCELLED otherwise
  //
  //
  dfs_service::ListFilesRequest request;
  dfs_service::ListFilesResponse response;
  ClientContext context;

  context.set_deadline(std::chrono::system_clock::now() +
                       std::chrono::milliseconds(this->deadline_timeout));

  Status status = this->service_stub->ListFiles(&context, request, &response);

  if (status.ok()) {
    std::cout << "Files in directory:\n";
    for (const auto &file : response.files()) {
      if (file.name().empty()) {
        continue;
      }

      std::cout << "Name: " << file.name()
                << ", Modified at: " << file.modified_at() << "\n";
      file_map->insert({file.name(), file.modified_at()});
    }
  } else {
    std::cerr << "Error: " << status.error_message() << std::endl;
    return StatusCode::CANCELLED;
  }
  return StatusCode::OK;
}

grpc::StatusCode DFSClientNodeP2::Stat(const std::string &filename,
                                       void *file_status) {

  //
  // STUDENT INSTRUCTION:
  //
  // Add your request to get the status of a file here. Refer to the Part 1
  // student instruction for details on the basics.
  //
  // You can start with your Part 1 implementation and add any additional
  // status details that would be useful to your solution.
  //
  // The StatusCode response should be:
  //
  // StatusCode::OK - if all went well
  // StatusCode::DEADLINE_EXCEEDED - if the deadline timeout occurs
  // StatusCode::NOT_FOUND - if the file cannot be found on the server
  // StatusCode::CANCELLED otherwise
  //
  //
  dfs_service::FileStatusRequest request;
  dfs_service::FileStatusResponse response;
  ClientContext context;

  request.set_request(filename);

  Status status = this->service_stub->GetStatus(&context, request, &response);

  if (!status.ok()) {
    return StatusCode::CANCELLED;
  }

  std::cout << "Name: " << response.name()
            << ", Modified at: " << response.modified_at()
            << ", File size: " << response.file_size() << "\n";

  return StatusCode::OK;
}

void DFSClientNodeP2::InotifyWatcherCallback(std::function<void()> callback) {

  //
  // STUDENT INSTRUCTION:
  //
  // This method gets called each time inotify signals a change
  // to a file on the file system. That is every time a file is
  // modified or created.
  //
  // You may want to consider how this section will affect
  // concurrent actions between the inotify watcher and the
  // asynchronous callbacks associated with the server.
  //
  // The callback method shown must be called here, but you may surround it with
  // whatever structures you feel are necessary to ensure proper coordination
  // between the async and watcher threads.
  //
  // Hint: how can you prevent race conditions between this thread and
  // the async thread when a file event has been signaled?
  //

  m.lock();
  callback();
  m.unlock();
}

//
// STUDENT INSTRUCTION:
//
// This method handles the gRPC asynchronous callbacks from the server.
// We've provided the base structure for you, but you should review
// the hints provided in the STUDENT INSTRUCTION sections below
// in order to complete this method.
//
void DFSClientNodeP2::HandleCallbackList() {

  void *tag;

  bool ok = false;

  DIR *dir = opendir(MountPath().c_str());

  if (!dir) {
    perror("dir");
    return;
  }

  //
  // STUDENT INSTRUCTION:
  //
  // Add your file list synchronization code here.
  //
  // When the server responds to an asynchronous request for the CallbackList,
  // this method is called. You should then synchronize the
  // files between the server and the client based on the goals
  // described in the readme.
  //
  // In addition to synchronizing the files, you'll also need to ensure
  // that the async thread and the file watcher thread are cooperating. These
  // two threads could easily get into a race condition where both are trying
  // to write or fetch over top of each other. So, you'll need to determine
  // what type of locking/guarding is necessary to ensure the threads are
  // properly coordinated.
  //

  // Block until the next result is available in the completion queue.
  while (completion_queue.Next(&tag, &ok)) {
    {
      //
      // STUDENT INSTRUCTION:
      //
      // Consider adding a critical section or RAII style lock here
      //

      // The tag is the memory location of the call_data object
      AsyncClientData<FileListResponseType> *call_data =
          static_cast<AsyncClientData<FileListResponseType> *>(tag);

      dfs_log(LL_DEBUG2) << "Received completion queue callback";

      // Verify that the request was completed successfully. Note that "ok"
      // corresponds solely to the request for updates introduced by Finish().
      // GPR_ASSERT(ok);
      if (!ok) {
        dfs_log(LL_ERROR) << "Completion queue callback not ok.";
      }

      if (ok && call_data->status.ok()) {

        dfs_log(LL_DEBUG3) << "Handling async callback ";

        //
        // STUDENT INSTRUCTION:
        //
        // Add your handling of the asynchronous event calls here.
        // For example, based on the file listing returned from the server,
        // how should the client respond to this updated information?
        // Should it retrieve an updated version of the file?
        // Send an update to the server?
        // Do nothing?
        //

        const auto &server_files = call_data->reply.response();
        std::set<std::string> client_files;
        struct dirent *entry;

        while ((entry = readdir(dir)) != nullptr) {
          std::string client_file_name = entry->d_name;
          if (client_file_name == "." || client_file_name == ".." ||
              client_file_name == ".gitignore") {
            continue;
          }

          client_files.insert(client_file_name);

          bool exists_on_server = false;
          for (const auto &server_file : server_files) {
            if (server_file.name() == client_file_name) {
              exists_on_server = true;

              struct stat fileInfo;
              stat(WrapPath(client_file_name).c_str(), &fileInfo);
              auto client_mtime = fileInfo.st_mtime * 1000; // Convert to ms
              std::uint32_t client_checksum = dfs_file_checksum(
                  WrapPath(client_file_name), &this->crc_table);

              if (server_file.deleted()) {
                std::remove(WrapPath(client_file_name).c_str());
              } else if (client_mtime > server_file.modified_at() &&
                         client_checksum != server_file.checksum()) {
                m.lock();
                this->Store(client_file_name);
                m.unlock();
              } else if (client_mtime < server_file.modified_at() &&
                         client_checksum != server_file.checksum()) {
                m.lock();
                this->Fetch(client_file_name);
                m.unlock();
              }
              break;
            }
          }

          if (!exists_on_server) {
            m.lock();
            this->Store(client_file_name);
            m.unlock();
          }
        }

        rewinddir(dir);

        for (const auto &server_file : server_files) {
          if (client_files.find(server_file.name()) == client_files.end() &&
              !server_file.deleted()) {
            m.lock();
            this->Fetch(server_file.name());
            m.unlock();
          }
        }

      } else {
        dfs_log(LL_ERROR) << "Status was not ok. Will try again in "
                          << DFS_RESET_TIMEOUT << " milliseconds.";
        dfs_log(LL_ERROR) << call_data->status.error_message();
        std::this_thread::sleep_for(
            std::chrono::milliseconds(DFS_RESET_TIMEOUT));
      }

      // Once we're complete, deallocate the call_data object.
      delete call_data;

      //
      // STUDENT INSTRUCTION:
      //
      // Add any additional syncing/locking mechanisms you may need here
    }

    // Start the process over and wait for the next callback response
    dfs_log(LL_DEBUG3) << "Calling InitCallbackList";
    InitCallbackList();
  }
}

/**
 * This method will start the callback request to the server, requesting
 * an update whenever the server sees that files have been modified.
 *
 * We're making use of a template function here, so that we can keep some
 * of the more intricate workings of the async process out of the way, and
 * give you a chance to focus more on the project's requirements.
 */
void DFSClientNodeP2::InitCallbackList() {
  CallbackList<FileRequestType, FileListResponseType>();
}

//
// STUDENT INSTRUCTION:
//
// Add any additional code you need to here
//
