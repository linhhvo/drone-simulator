**Project Name: Oscar**

### Overview

This project will stimulate delivery drones moving from a "store" to deliver the goods to the "buyer". The simulator will have a 2D top-down map containing obstacles where the drone cannot move through. When a client is connected to the server, it will be in an idle state and a drone is not spawn on the map until a delivery task is received. The finish position for that drone will also be marked on the map based on the task.

The drones will be controlled manually through a GUI. The user will use keyboard inputs to adjust a drone's movement direction and acceleration. The goal for the client is to guide the drone to the finish position without colliding into obstacles or other drones on the map. Once the drone reaches the finish position, the user can choose to disconnect or receive another task (new start and finish positions). 

Multiple clients can connect simultaneously and control multiple drones on the map at the same time. When a client is disconnected, the drone will disappear from the map and if the client is reconnected, a new drone is assigned and needs to wait for a task again. There will be a chat forum for users to communicate after successfully connected. 

### Client description

There will be two kinds of clients: 
- One client is the task coordinator that will ask the user for start and finish positions. This client will then send the positions to a drone on the map that is not working on another task. This client will be a graphical interface showing the world map and a list of connected drones with their statuses (e.g., Idle, Started, Completed). The user can select positions on the map and choose an idle drone to send the task to. An alternative implementation is assigning task automatically with random start and finish positions to the first available drone. 
- The second client will be a graphical interface for user interaction. This client will show the same map but with the drones and its assigned start and finish positions. Keyboard inputs (arrow keys) will be captured to control the drone's movements. There will be collision detection when a drone collide with an obstacle, a wall, or another drone. 

**Macroquad** will be used to create both graphical interfaces. **Serde** will also be used for serializing and deserializing data structures. 

### Protocol message format

The protocol messages will use a common format: Message length - Message ID - Message Type - Payload. The base protocol messages are implemented in addition to the messages outlined below.

The interaction client will send the following message types to the server:
- Register user: USR *username* 
- Update drone position: POS *map coordinates*  
- Update drone velocity: VEL *drone velocity data* 
- Update drone status: STT *status* 

The task coordinator client will send the following message types to the server:
- Register coordinator client: USR **coordinator** (coordinator is a fixed username assigned only to this client)
- Assign task: TSK *drone ID, start and finish coordinates* 

The server will send the following message types:
- Initialize map: MAP *map dimensions and obstacle positions* (to both clients)
- Assign Task: TSK *drone ID, start and finish coordinates* (to specific interaction client)
- Broadcast drone positions: POS *drone ID and map coordinates* (to all connected interaction clients)
- Update drones' status: STT *drone ID and status* (to coordinator client)
