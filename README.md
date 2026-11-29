# chatapp
this is a chat app that i vibecoded using deepseek and claude. features:
- messaging (one public room, dms for online users, private rooms)
- media support (you can send images, videos, audios, files and more)
- names and pfps (no account required)
- replies, reactions, forwarding, message editing and deletion 
- admin panel (ban/kick/mute, slowmode, announcement to everyone, deleting all messages in room)
and that should be it \

install:
- Dependencies: nodejs, npm, ngrok (with ngrok set up)
```bash
git clone https://github.com/mrrobotlarper67/chatapp.git && cd chatapp
npm install # only run this once
ADMIN_PASSWORD=yourpassword npm start # replace yourpassword with your admin password choose any

# in new terminal run
ngrok http 3000 --url yourngrokwebsite
```

