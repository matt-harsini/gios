# Project 4 Part 1

This part of the project was relatively straight forward. The only thing worth noting is that we used grpc streams for fetching and storing file data to send data between clients and servers.

# Project 4 Part 2

Making sure that clients and server file directories were constantly in sync posed many challenges and edge cases. How can we ensure that all clients connected to a server has the same files in their mount directories?

We accomplish this by making use of data structures on the server side to keep track of which client is currently modifying/deleting the resource they are requesting. The server also keeps track of a 'tombstone' data structure to keep track of deleted files.

The tombstone data structure is important in this case because it solves the problem where the client has a file that the server doesn't have, but the client does not know whether that file should be deleted or stored (in the case of a new file). 

The server keeps track of all deleted files and sends that to all clients by polling. The client then receives this information and it is up to the clients to determine what changes need to be made in their mount directories to stay in sync.

In the case of the tombstone data structure, the client would compare the modify times of the files to decide whether or not the file should be stored or deleted. If the file has a newer `mtime` then the server's deleted file, the client would store the file, else the client would delete it.

The downside of this approach is that if we wanted to scale our distributed file system to server many clients, then keeping such a data structure in memory would not suffice. We would need a separate database store to consider in the case of millions of clients and millions of files. 

The server also keeps a mutex for it's map data structure, which servers as a way to tell which client is currently holding a specified resource/file. The map key is the filename and the value is a struct with the fields mutex and client id. However, having a mutex for every single file is not necessary, as I only need a global mutex for the map variable. If I were going to approach this project again, I would just remove the struct as the value and just map the key to the client id.

