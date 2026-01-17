# gios-pr1

# Warmup (Echo):
We start with a simple server and client architecture for sending bytes through C sockets over the network. All `echoserver` is doing is receiving the data from the client and sending it back, then the client is printing the data out. The server loops forever waiting for incoming connections. Pretty straightforward here. One thing to note is that we are using `getaddrinfo`, which is effectively doing a DNS lookup from our host name, and fills out the structures needed to call the `socket()` system call. Though this step of calling `getaddrinfo()` isn't necessary, it greatly simplifies the process of filling out those structures manually and having to worry about iPv4 vs iPV6 requirements.   

# Warmup (Transfer file):
To improve the reliability of Echoserver, I decided to take a snippet from Beej's guide to network programming into my own code. After I call `getaddrinfo()`, I loop over the results and I bind/connect to the first node in the linked list that has a valid host and service representing a socket. This can help if we wanted to host our server and client on the cloud. For `transferclient.c`, I essentially loop forever until I received 0 bytes received from recv, which means that the server closed the connection. The server will only close the connection once it is done from reading the entire file, and sends that data over to the client.

In order to solve the problem of not reading all the bytes and sending all the chunks that is needed to transfer a file in `transferserver.c`, I implemented nested while loops that keeps on checking whether it has either successfully read the entire file, if it hasn't, `read()` returns a chunk of bytes that was read during the iteration, then I keep track of an offset while sending that chunk to the client. So I get a chunk that is returned from `read()`, then I keep sending bits of that chunk to the client until the offset is greater or equal to the read bytes. I also needed to look at Beej's send all function in his guide to network programming, so my code is similar to his.

On the client side, it's the same idea. I first receive the chunk of bytes that was sent from the server, I keep a track of an offset while writing those bytes to a file, and until the offset is greater or equal to the received bytes, I continue the next iteration for the next chunk sent out from the server. When `read()` returns 0 on the server side, it will close the client socket connection, then wait for the next connection enqueued on `accept()`.

For testing the code, I essentially made sure that I'm handling error codes and values everywhere I'm calling a system call, and using `perror()` to print those contents to stdout whenever I'm running a file for local execution or on gradescope. I've also tested my code against different file lengths and contents, which resulted in some issues due to faulty logic in my code, which I fixed.

# Part 1
Starting with `gfserver.c`, the two main parts of this was parsing the header correctly and sending the file over (which I basically reused the logic from `transferserver.c`).

For parsing the header, I essentially first recv() until I reach the header marker and store the contents of the bytes received into a buffer. I then loop over that buffer and compare each character byte with a constant string that matches the requirements of this project regarding a valid header, if a single character doesn't match, I know that the header received is invalid. 

Though this design is simple and it works, it can cause a problem down the road if we wanted to add more methods to `GETFILE`, perhaps a method like PUT or DELETE, just like HTTP. I would essentially have to go back and add more logic and functionality to support those methods, but since we are only testing `"GETFILE GET <file-name>\r\n\r\n"`, I essentially read the first 12 characters, see if that matches, then store the file-name in a buffer until I see a \r, if I do, I stop the loop and make sure my ctx struct has those buffers stored. If the header is deemed to be invalid, I would set the appropriate status in my ctx struct and use that to send a header response to the client. If a file wasn't found or an error would happen on the server-side, I would also set the respective status and send the header response appropriately.

Once we are done with parsing the header contents and we deem the file to exist, I call the handler which sends `gfs_sendheader` and gfs_send for me. `gfs_sendheader` basically reads the status I passed in to handler and builds the appropriate header to send to the client. gfs_send sends the actual file contents, which is the same logic I had used for `transferserver.c`. I keep track of an offset and keep sending `n` bytes until I the offset has reached the length of the file contents.

The rest of the logic was just implementing the rest of the setter functions, which was pretty straightforward. 

With `gfclient.c`, it's kind of the same idea. First I build a string with the appropriate header with file-name to request, send the entire string over to the server. I then `recv()` after, reading one byte at a time until I reach the end of the header marker. Reading up to one byte at a time is really important. I don't want to read some data that was after the header marker, which would be apart of the file contents. So after I read one byte from `recv()`, I call a helper function to verify if the entire header marker is present, if it is, I keep track of the position after the header marker ends, which I know will contain the file contents. I know that the header will be invalid if it can't find the header marker at all, since it needs a header marker be valid. 

Once the header marker is present and verified, I start reading the file contents, which is similar to the logic I've used in `transferclient.c/transferserver.c`. I call `recv()`, then pass the bytes returned into `writefunc` while keeping track of an offset.

Throughout the development of this project, I've made sure to test the code by using the binaries provided by Piazza, while also handling every error return case when calling functions. Following this process made testing the code on gradescope much more simpler. 

I think the project readme could be more descriptive and mention was `gfs_handler()` is actually doing in the code, I've probably wasted some hours reimplementing logic that was already handled by `gfs_handler()`, such as opening the file from server_root. If this was mentioned, I wouldn't have wasted time on that as well as trying to figure out how gfs_handler was working. It should be mentioned in the readme that `gfs_handler` calls `gfs_sendheader` and `gfs_send` for you.

# Part 2

For both client and server, I implemented the boss-worker multi-threaded pattern. The boss is only responsible for enqueuing requests/responses to the global shared queue, so no mutex is needed for the boss/main thread since it's only one thread adding to the queue. The workers are responsible for dequeuing the global shared queue for a response/request object with a mutex, and then act on that data.

For the server, every time the handler is called, I create a request object and add that to the global queue. I then store the the pointer to the ctx struct in my request object before setting `*ctx = NULL`, to follow the memory ownership model. 

Below is a diagram I had made to represent how double pointers work, and in this example, I would dereference the pointer to get to `node`, and set `node = NULL` just like how I am doing it in my handler for server. This is important to do if we want to notify the caller of the function that the memory ownership has changed, so they don't have to worry about freeing the `malloc'd` memory. 

![alt text](image.png)

The boss thread for the server is just continuously running `gfserver_serve`, while the worker threads are running an infinite while loop and checking if the queue is empty, if not, it pops off a node from the queue which contains the file path, where we then call `content_get` to get the file descriptor. Logic for sending the is mostly the same on previous parts/warmups. 

Throughout this part of the project, I ran into issues with race conditions with my global shared queue having an underflow, I added an additional if check to see if the queue was not empty before popping off of it, which worked. But I don't think this approach is future-proof and it can still hit some edge cases. I'm not exactly sure how I would be able to completely solve it but if I had more time I would look into a more error-proof way to handle those edge cases.

I tested server with the binaries posted on Piazza, I could have definitely improved on this by writing my own test cases with a testing framework like `CMocka`, but just brute forced it with manually testing against the binary provided and handling error cases.

For the client, the boss enqueues all the requests upfront with how much `nrequests` is, and then enqueuing more poison pills to let the worker_threads know to stop running. I have tried other methods such as keeping a counter to track the number of requests served has met the total number of nrequests, but I dealt with race conditions even after using a mutex or using safe atomic operations to update the global counter. So I decided to take the poison pill route by enqueuing `N nodes` to the queue. This can be improved to just having one poison pill node enqueued, and just enqueuing the poison pill again before the worker thread terminates. This approach would be better for conserving more memory and I would have implemented it this way if I had more time. Also tested client using the binaries provided on piazza.
