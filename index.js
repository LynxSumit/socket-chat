import express from "express";
import { createServer } from "node:http";
import { fileURLToPath } from "node:url";
import { dirname, join } from "node:path";
import { Server } from "socket.io";
import mongoose from "mongoose";
import bcrypt from "bcrypt";
import dotenv from "dotenv"


const app = express();
const server = createServer(app);
const io = new Server(server);

dotenv.config()



const __dirname = dirname(fileURLToPath(import.meta.url));

app.use(express.json());
app.use(express.static(__dirname));




const userSchema = new mongoose.Schema({
  name: String,
  username: { type: String, unique: true },
  email: { type: String, unique: true },
  password: String,
  createdAt: { type: Date, default: Date.now }
});
const User = mongoose.model("User", userSchema);

const messageSchema = new mongoose.Schema({
  room: String,
  sender: String,
  msg: String,
  timestamp: { type: Date, default: Date.now }
});
const Message = mongoose.model("Message", messageSchema);

const roomSchema = new mongoose.Schema({
  name: { type: String, unique: true },
  creator: String,
  users: [String],
  createdAt: { type: Date, default: Date.now },
});
const Room = mongoose.model("Room", roomSchema);


const activeRooms = new Map(); 
const userSockets = new Map(); 


app.post("/register", async (req, res) => {
  const { name, username, email, password } = req.body;

  if (!name || !username || !email || !password) {
    return res.status(400).send({ success: false, message: "All fields are required" });
  }
  
  if (password.length < 6) {
    return res.status(400).send({ success: false, message: "Password must be at least 6 characters" });
  }

  try {

    const existingUser = await User.findOne({ 
      $or: [{ username }, { email }] 
    });
    
    if (existingUser) {
      const field = existingUser.username === username ? "Username" : "Email";
      return res.status(400).send({ 
        success: false, 
        message: `${field} already exists` 
      });
    }

    const hashed = await bcrypt.hash(password, 12);
    const newUser = new User({ name, username, email, password: hashed });
    await newUser.save();
    
    res.status(201).send({ success: true, message: "Registration successful" });
  } catch(err) {
    console.error("Registration error:", err);
    res.status(500).send({ 
      success: false, 
      message: "Registration failed. Please try again." 
    });
  }
});

app.post("/login", async (req, res) => {
  const { username, password } = req.body;
  
  if (!username || !password) {
    return res.status(400).send({ 
      success: false, 
      message: "Username and password are required" 
    });
  }

  try {
    const user = await User.findOne({ username });
    if (user && await bcrypt.compare(password, user.password)) {
      res.send({ 
        success: true, 
        user: { 
          username: user.username, 
          name: user.name,
          email: user.email
        } 
      });
    } else {
      res.status(401).send({ 
        success: false, 
        message: "Invalid username or password" 
      });
    }
  } catch(err) {
    console.error("Login error:", err);
    res.status(500).send({ 
      success: false, 
      message: "Login failed. Please try again." 
    });
  }
});


io.on("connection", (socket) => {
  console.log(`User connected: ${socket.id}`);
  let currentUser = null;
  let currentRoom = null;

  socket.on("userOnline", (username) => {
    currentUser = username;
    userSockets.set(username, socket.id);
    console.log(`${username} is online`);
  });


  socket.on("createRoom", async (data) => {
    const { username, room } = data;
    
    if (!username || !room) {
      socket.emit("error", "Username and room name are required");
      return;
    }

    try {
      const existingRoom = await Room.findOne({ name: room });
      if (existingRoom) {
        socket.emit("roomExists", { room });
        return;
      }

      const newRoom = new Room({
        name: room,
        creator: username,
        users: [username]
      });
      await newRoom.save();

    
      socket.join(room);
      currentRoom = room;

      
      activeRooms.set(room, new Set([username]));

      socket.emit("roomCreated", { room, creator: username });
      console.log(`${username} created room: ${room}`);

    } catch(err) {
      console.error("Create room error:", err);
      socket.emit("error", "Failed to create room");
    }
  });


  socket.on("joinRoom", async (data) => {
    const { username, room } = data;
    
    if (!username || !room) {
      socket.emit("error", "Username and room name are required");
      return;
    }

    try {
      const existingRoom = await Room.findOne({ name: room });
      if (!existingRoom) {
        socket.emit("roomNotFound", { room });
        return;
      }

      if (currentRoom) {
        socket.leave(currentRoom);
        const roomUsers = activeRooms.get(currentRoom);
        if (roomUsers) {
          roomUsers.delete(username);
          socket.to(currentRoom).emit("userLeft", { 
            user: username, 
            users: Array.from(roomUsers) 
          });
        }
      }

      socket.join(room);
      currentRoom = room;


      if (!activeRooms.has(room)) {
        activeRooms.set(room, new Set());
      }
      activeRooms.get(room).add(username);

      await Room.updateOne(
        { name: room }, 
        { $addToSet: { users: username } }
      );

      const history = await Message.find({ room })
        .sort({ timestamp: -1 })
        .limit(50)
        .lean();
      
      history.reverse();

      const roomUsers = Array.from(activeRooms.get(room));
      
      socket.emit("roomJoined", { 
        room, 
        users: roomUsers, 
        history,
        isNew: !existingRoom.users.includes(username)
      });

      socket.to(room).emit("userJoined", { 
        user: username, 
        users: roomUsers 
      });

      console.log(`${username} joined room: ${room}`);

    } catch(err) {
      console.error("Join room error:", err);
      socket.emit("error", "Failed to join room");
    }
  });

  socket.on("leaveRoom", async (data) => {
    const { username, room } = data;
    
    if (!room || !username) return;

    try {
      socket.leave(room);
      
 
      const roomUsers = activeRooms.get(room);
      if (roomUsers) {
        roomUsers.delete(username);
        
       
        socket.to(room).emit("userLeft", { 
          user: username, 
          users: Array.from(roomUsers) 
        });
      }

      currentRoom = null;
      console.log(`${username} left room: ${room}`);

    } catch(err) {
      console.error("Leave room error:", err);
    }
  });

  
  socket.on("chat message", async (data) => {
    const { room, msg, sender } = data;

    if (!room || !msg || !sender) {
      socket.emit("error", "Invalid message data");
      return;
    }

    if (msg.trim().length === 0) {
      socket.emit("error", "Message cannot be empty");
      return;
    }

    if (msg.length > 1000) {
      socket.emit("error", "Message is too long");
      return;
    }

    try {
     
      const message = new Message({ room, sender, msg: msg.trim() });
      await message.save();

     
      io.to(room).emit("chat message", { msg: msg.trim(), sender });
      
      console.log(`Message in ${room} from ${sender}: ${msg.trim()}`);

    } catch(err) {
      console.error("Chat message error:", err);
      socket.emit("error", "Failed to send message");
    }
  });

  socket.on("disconnect", () => {
    if (currentUser && currentRoom) {
      const roomUsers = activeRooms.get(currentRoom);
      if (roomUsers) {
        roomUsers.delete(currentUser);
        socket.to(currentRoom).emit("userLeft", { 
          user: currentUser, 
          users: Array.from(roomUsers) 
        });

      }
      
      userSockets.delete(currentUser);
      console.log(`${currentUser} disconnected from ${currentRoom}`);
    }
    console.log(`Socket disconnected: ${socket.id}`);
  });
});

process.on('unhandledRejection', (err) => {
  console.error('Unhandled Promise Rejection:', err);
});

process.on('uncaughtException', (err) => {
  console.error('Uncaught Exception:', err);
  process.exit(1);
});
mongoose.connect(`${process.env.MONGO_URI}/chatApp`).then(() => {
    server.listen(3000, () => {
        console.log("🚀 Server running at http://localhost:3000");
        console.log("📊 Database connected");
    });
}).catch(err => {

    console.error("Error Connecting db.")
})
