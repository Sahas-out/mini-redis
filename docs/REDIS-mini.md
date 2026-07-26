### Server
- manages opening of client sockets and firing go routines for each client.
- handles opening and closing of client connections. 
- In Intial version there can only be one instance of server later we can shard the keys for different instances of server.

### Client-Routine Reciever
- entry point for client requests parses requests and puts then on job queue.
-  See the event-driven behavioural diagram for routine. ![[design.excalidraw]]
- delievers a status = done signal to the store thread signalling its work for one event loop is done.
### Client-routine Sender
- waits for sending results job and then send the results to the sender.
-  See the event-driven behavioural diagram for routine. ![[design.excalidraw]]
### dataStore
- doubly linklist structure + hashmap for keys -> nodes.
- lru eviction
### Store
- serialize and Process all requests of the clients.
-  See the event-driven behavioural diagram for routine. ![[design.excalidraw]]