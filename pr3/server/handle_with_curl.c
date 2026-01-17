#include "gfserver.h"
#include "proxy-student.h"
#include <curl/curl.h>
#include <curl/easy.h>
#define MAX_REQUEST_N 512
#define BUFSIZE (6218)

/*
Put your implementation here. You can add any additional functions you may need!
*/

struct res_data {
  gfcontext_t *ctx;
  int write_len;
};

size_t write_func(char *ptr, size_t size, size_t nmemb, void *userdata) {
  if (ptr == NULL || nmemb == 0) {
    printf("Error: No data to send");
    return 0;
  }
  struct res_data *data = (struct res_data *)userdata;
  int sent = gfs_send((data)->ctx, ptr, nmemb);
  (data)->write_len += sent;
  return sent;
}

ssize_t handle_with_curl(gfcontext_t *ctx, const char *path, void *arg) {
  (void)ctx;
  (void)arg;
  (void)path;

  errno = ENOSYS;

  char buffer[BUFSIZE];
  char *data_dir = arg;
  struct res_data *data = malloc(sizeof(struct res_data));
  size_t file_len = 0;
  long response_code;
  (data)->ctx = ctx;
  (data)->write_len = 0;

  strncpy(buffer, data_dir, BUFSIZE);
  strncat(buffer, path, BUFSIZE);

  CURL *myHandle;
  CURLcode result;
  myHandle = curl_easy_init();

  curl_easy_setopt(myHandle, CURLOPT_URL, buffer);
  curl_easy_setopt(myHandle, CURLOPT_NOBODY, 1L);

  result = curl_easy_perform(myHandle);

  curl_easy_getinfo(myHandle, CURLINFO_RESPONSE_CODE, &response_code);
  printf("Response code: %lu\n", response_code);

  if (response_code == 404) {
    printf("Error code: %d, Error: %s\n", result, curl_easy_strerror(result));
    gfs_sendheader(ctx, GF_FILE_NOT_FOUND, 0);
    return 1;
  }

  curl_easy_setopt(myHandle, CURLOPT_NOBODY, 0L);
  curl_easy_setopt(myHandle, CURLOPT_WRITEFUNCTION, write_func);
  curl_easy_setopt(myHandle, CURLOPT_WRITEDATA, data);
  curl_easy_getinfo(myHandle, CURLINFO_CONTENT_LENGTH_DOWNLOAD_T, &file_len);

  gfs_sendheader(ctx, GF_OK, file_len);
  result = curl_easy_perform(myHandle);

  if (result != CURLE_OK) {
    printf("Error code: %d, Error: %s\n", result, curl_easy_strerror(result));
    return 1;
  }

  int write_len = (data)->write_len;
  curl_easy_cleanup(myHandle);
  free(data);

  return write_len;
}

/*
 * We provide a dummy version of handle_with_file that invokes handle_with_curl
 * as a convenience for linking!

 */
ssize_t handle_with_file(gfcontext_t *ctx, const char *path, void *arg) {
  return handle_with_curl(ctx, path, arg);
}
