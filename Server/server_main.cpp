#include <iostream>
#include <winsock2.h>
#include <windows.h>
#include <vector>
#include <string>
#include <thread>
#include <map>
#include <set>        
#include <algorithm>
#include <fstream>
#include <sstream>
#include "../Common/protocol.h"
#include "storage.h"
#include <ctime>

#pragma comment(lib, "ws2_32.lib") 

using namespace std;

// --- CẤU HÌNH PHÂN TÁN ---
const int MY_PORT = 8889;       // Port của server này
const int PEER_PORT = 8888;     // Port của server kia
const int CONNECT_PEER_PORT = 7777; // Port để kết nối sang server kia
const char* PEER_IP = "127.0.0.1"; // IP server kia (Localhost)

SOCKET peer_socket = INVALID_SOCKET; // Socket nối sang server kia
bool is_connected_to_peer = false;   // Cờ đánh dấu trạng thái kết nối

struct GroupInfo {
    string password;
    vector<SOCKET> members;
};

// --- BIẾN TOÀN CỤC ---
CRITICAL_SECTION data_cs; 
map<string, SOCKET> online_users;     
map<string, GroupInfo> groups;        

// Map lưu lời mời kết bạn đang chờ (RAM)
// Key: Người nhận (UserB) -> Value: Danh sách người mời (UserA, UserC...)
map<string, set<string> > pending_invites; 
map<string, set<string> > pending_sent_invites;

string trim(const string& str) {
    size_t first = str.find_first_not_of(" \t\r\n");
    if (string::npos == first) return "";
    size_t last = str.find_last_not_of(" \t\r\n");
    return str.substr(first, (last - first + 1));
}

// Hàm khởi tạo dữ liệu server từ database (File)
void init_server_data() {
    map<string, string> temp_groups;
    load_groups_to_memory(temp_groups);
    
    for (map<string, string>::iterator it = temp_groups.begin(); it != temp_groups.end(); ++it) {
        string name = it->first;
        string pass = it->second;
        GroupInfo g;
        g.password = pass;
        groups[name] = g;
    }
    cout << "[SYSTEM] Da load " << groups.size() << " nhom tu database." << endl;
}

// Hàm kiểm tra xem 1 chuỗi có nằm trong vector không
bool is_exist_in_vector(const string& val, const vector<string>& list) {
    for (size_t i = 0; i < list.size(); ++i) {
        if (list[i] == val) return true;
    }
    return false;
}

// Hàm gửi lại toàn bộ dữ liệu cũ cho Client sau khi đăng nhập thành công
void sync_client_data(SOCKET client, string username) {
    Message msg;
    
    // 1. Gửi danh sách bạn bè
    vector<string> friends = get_friend_list(username);
    msg.type = MSG_ADD_FRIEND_SUCC; 
    for (size_t i = 0; i < friends.size(); ++i) {
        strcpy(msg.target, friends[i].c_str());
        send(client, (char*)&msg, sizeof(Message), 0);
        Sleep(10); 
    }
    
    // 2. Gửi danh sách nhóm
    vector<string> my_groups = get_user_groups(username);
    msg.type = MSG_ADD_GROUP_SUCC; 
    for (size_t i = 0; i < my_groups.size(); ++i) {
        strcpy(msg.target, my_groups[i].c_str()); 
        send(client, (char*)&msg, sizeof(Message), 0);
        Sleep(10);
    }
    
    // 3. Gửi lịch sử chat cũ
    vector<string> history = get_user_history(username); 
    msg.type = MSG_HISTORY;
    
    for (size_t i = 0; i < history.size(); ++i) {
        stringstream ss(history[i]);
        string segment;
        vector<string> seglist;
        while(getline(ss, segment, '|')) seglist.push_back(segment);
        
        if (seglist.size() >= 4) {
            int type = stoi(seglist[0]);
            string sender = seglist[1];
            string target = seglist[2];
            string content = seglist[3];

            bool send_it = false;

            if (type == MSG_PRIVATE_CHAT) {
                bool is_involved = (username == sender || username == target);
                
                if (is_involved) {
                    string partner = (sender == username) ? target : sender;
                    if (is_exist_in_vector(partner, friends)) {
                        send_it = true;
                    }
                }
            } 
            else if (type == MSG_GROUP_CHAT) {
                if (is_exist_in_vector(target, my_groups)) {
                    send_it = true;
                }
            }
            
            if (send_it) {
                memset(msg.password, 0, 32);
                sprintf(msg.password, "%d", type);
                strcpy(msg.name, sender.c_str());
                strcpy(msg.target, target.c_str());
                strcpy(msg.data, content.c_str());
                send(client, (char*)&msg, sizeof(Message), 0);
                Sleep(5);
            }
        }
    }
}

// 2. Hàm xóa dòng trong file (An toàn tuyệt đối)
void remove_line_from_file(string filename, string text_to_remove) {
    string temp_file = filename + ".tmp";
    ifstream in(filename.c_str());
    ofstream out(temp_file.c_str());
    string line;
    
    if (!in.is_open()) {
        cout << "[ERROR] Khong mo duoc file: " << filename << endl;
        return;
    }

    string target = trim(text_to_remove);

    while (getline(in, line)) {
        string clean_line = trim(line);
        if (!clean_line.empty() && clean_line != target) {
            out << line << endl;
        }
    }
    in.close();
    out.close();
    
    remove(filename.c_str());
    rename(temp_file.c_str(), filename.c_str());
}

// Hàm này chạy trong luồng riêng, chuyên nghe ngóng từ Server kia
DWORD WINAPI handle_peer_incoming(LPVOID param) {
    SOCKET sock = (SOCKET)param;
    Message msg;
    cout << "[DISTRIBUTED] Da ket noi voi Peer Server!" << endl;

    ofstream *peer_file = NULL;

    while (true) {
        int ret = recv(sock, (char*)&msg, sizeof(Message), 0);
        if (ret <= 0) {
            cout << "[DISTRIBUTED] Mat ket noi voi Peer Server." << endl;
            is_connected_to_peer = false;
            break;
        }

        string target(msg.target);
        string sender(msg.name);

        // --- XỬ LÝ LƯU TRỮ KHI NHẬN ĐƯỢC TỪ PEER ---

        // 1. Nếu là tin nhắn Chat -> LƯU VÀO FILE LỊCH SỬ CỦA SERVER NÀY
        if (msg.type == MSG_PRIVATE_CHAT) {
            save_message(sender, target, msg.data, MSG_PRIVATE_CHAT);
        } 
        else if (msg.type == MSG_GROUP_CHAT) {
            save_message(sender, target, msg.data, MSG_GROUP_CHAT);
        }

        // 2. Nếu là lời mời kết bạn -> LƯU VÀO RAM CỦA SERVER NÀY
        else if (msg.type == MSG_FRIEND_REQ) {
            EnterCriticalSection(&data_cs);
            pending_invites[target].insert(sender); // Lưu để target login lại vẫn thấy
            LeaveCriticalSection(&data_cs);
        }

        // 3. Nếu là chấp nhận kết bạn -> XÓA PENDING, LƯU BẠN BÈ
        else if (msg.type == MSG_FRIEND_ACCEPT) {
            string req_sender = msg.target; // Người gửi lời mời ban đầu (q) - Đang ở server này
            string req_accepter = msg.name; // Người chấp nhận (qq) - Ở server kia

            // A. LƯU VÀO DB CỦA SERVER NÀY (Để q cũng có bạn)
            add_friend_db(req_sender, req_accepter); 

            EnterCriticalSection(&data_cs);
            
            // B. XÓA TRONG DANH SÁCH "ĐANG CHỜ" (Outbox)
            // (Để q không thấy dòng "Đang chờ qq" nữa)
            if (pending_sent_invites.find(req_sender) != pending_sent_invites.end()) {
                pending_sent_invites[req_sender].erase(req_accepter);
            }
            
            // C. THÔNG BÁO CHO USER (Nếu đang online)
            if (online_users.find(req_sender) != online_users.end()) {
                // Lúc này mới đổi thành SUCC để Client hiện lên UI
                Message notify = msg;
                notify.type = MSG_ADD_FRIEND_SUCC; 
                strcpy(notify.target, req_accepter.c_str()); // Client q cần biết ai vừa accept mình
                
                send(online_users[req_sender], (char*)&notify, sizeof(Message), 0);
            }
            LeaveCriticalSection(&data_cs);
            
            cout << "[SYNC FRIEND] Da luu ket ban cho " << req_sender << " voi " << req_accepter << endl;
        }

        // --- CHUYỂN TIẾP CHO USER NẾU ĐANG ONLINE ---
        EnterCriticalSection(&data_cs);
        
        // Chat riêng / Kết bạn / System notify
        if (online_users.find(target) != online_users.end()) {
            send(online_users[target], (char*)&msg, sizeof(Message), 0);
        }
        
        // Chat nhóm (Phải gửi cho tất cả thành viên trong nhóm đang ở server này)
        else if (msg.type == MSG_GROUP_CHAT) {
             if (groups.find(target) != groups.end()) {
                 vector<SOCKET>& mems = groups[target].members;
                 for (size_t i = 0; i < mems.size(); ++i) {
                     send(mems[i], (char*)&msg, sizeof(Message), 0);
                 }
             }
        }

        else if (msg.type == MSG_UNFRIEND) {
            string requester = msg.name;   // Người hủy (A - bên server kia)
            string target = msg.target;    // Người bị hủy (B - bên server này)

            cout << "[SYNC UNFRIEND] Nhan yeu cau tu " << requester << " xoa " << target << endl;

            // 1. QUAN TRỌNG: XÓA DB BÊN NÀY (Đồng bộ dữ liệu 2 server)
            // Nếu không xóa, lần sau B login vào vẫn thấy A là bạn
            string line1 = requester + "|" + target;
            string line2 = target + "|" + requester;
            remove_line_from_file("Server/Data/friends.txt", line1);
            remove_line_from_file("Server/Data/friends.txt", line2);

            // 2. NẾU B ĐANG ONLINE -> BÁO CLIENT B CẬP NHẬT UI
            EnterCriticalSection(&data_cs);
            if (online_users.find(target) != online_users.end()) {
                Message notify;
                notify.type = MSG_REMOVE_CONTACT; // Type để client xóa item
                strcpy(notify.target, requester.c_str()); // Xóa ai? Xóa A.
                
                send(online_users[target], (char*)&notify, sizeof(Message), 0);
            }
            LeaveCriticalSection(&data_cs);
        }

        if (msg.type == MSG_FILE_START) {
            string fname(msg.data); // Đây là new_fname (có timestamp) từ bên kia gửi sang
            string save_path = "Server/Data/Files/" + fname;
            
            peer_file = new ofstream(save_path.c_str(), ios::binary);
            cout << "[SYNC FILE] Dang dong bo file tu Peer: " << fname << endl;
        }
        else if (msg.type == MSG_FILE_DATA) {
            if (peer_file && peer_file->is_open()) {
                int chunk_len = atoi(msg.password);
                if (chunk_len > 0) peer_file->write(msg.data, chunk_len);
            }
        }
        else if (msg.type == MSG_FILE_END) {
            if (peer_file) {
                peer_file->close();
                delete peer_file;
                peer_file = NULL;
                cout << "[SYNC FILE] Dong bo xong file." << endl;
            }

            // Sau khi nhận xong file -> Báo cho User bên này biết để tải
            // Lưu ý: msg.data lúc này chứa tên file
            Message notify;
            notify.type = MSG_FILE_NOTIFY;
            strcpy(notify.name, sender.c_str());
            strcpy(notify.target, target.c_str());
            strcpy(notify.data, msg.data); // Tên file
            
            EnterCriticalSection(&data_cs);
            // Nếu là chat riêng
            if (online_users.find(target) != online_users.end()) {
                send(online_users[target], (char*)&notify, sizeof(Message), 0);
            }
            // Nếu là chat nhóm -> Gửi cho các mem trong nhóm thuộc server này
            else if (groups.find(target) != groups.end()) {
                 vector<SOCKET>& mems = groups[target].members;
                 for (size_t i = 0; i < mems.size(); ++i) {
                     send(mems[i], (char*)&notify, sizeof(Message), 0);
                 }
            }
            LeaveCriticalSection(&data_cs);
            
            // Server bên này cũng lưu lịch sử chat luôn cho chắc
             string history_content = "[FILE] " + string(msg.data);
             int type_save = (groups.find(target) != groups.end()) ? MSG_GROUP_CHAT : MSG_PRIVATE_CHAT;
             save_message(sender, target, history_content, type_save);
        }
        
        LeaveCriticalSection(&data_cs);
    }
    if (peer_file) delete peer_file;
    return 0;
}

// Hàm thử kết nối sang Server kia
void try_connect_to_peer() {
    if (is_connected_to_peer) {
        cout << "[PEER] Da ket noi roi!" << endl;
        return;
    }

    SOCKET sock = socket(AF_INET, SOCK_STREAM, 0);
    sockaddr_in peer_addr;
    peer_addr.sin_family = AF_INET;
    peer_addr.sin_port = htons(CONNECT_PEER_PORT);
    peer_addr.sin_addr.s_addr = inet_addr(PEER_IP);

    cout << "[PEER] Dang ket noi toi Server 8888 (port " << CONNECT_PEER_PORT << ")..." << endl;

    if (connect(sock, (sockaddr*)&peer_addr, sizeof(peer_addr)) == 0) {
        peer_socket = sock;
        is_connected_to_peer = true;
        cout << "[PEER] Ket noi thanh cong toi Server 8888!" << endl;
        CreateThread(NULL, 0, handle_peer_incoming, (LPVOID)sock, 0, NULL);
    } else {
        cout << "[ERROR] Khong the ket noi toi Server 8888. Chay doc lap." << endl;
        closesocket(sock);
    }
}


// Hàm xử lý từng client kết nối
DWORD WINAPI handle_client(LPVOID param) {
    SOCKET client_socket = (SOCKET)param;
    Message msg;
    bool is_logged_in = false;
    string my_name = "";

    // BIẾN ĐỂ XỬ LÝ NHẬN FILE
    ofstream *current_file = NULL;
    string current_filename = "";
    
    while (true) {

        memset(&msg, 0, sizeof(Message));

        int bytes = recv(client_socket, (char*)&msg, sizeof(Message), 0);
        if (bytes <= 0) break;

        // 1. ĐĂNG NHẬP
        if (msg.type == MSG_LOGIN_REQ) {
            bool ok = check_login(msg.name, msg.password);
            Message response;
            if (ok) {
                response.type = MSG_LOGIN_SUCCESS;
                send(client_socket, (char*)&response, sizeof(Message), 0);
                
                is_logged_in = true;
                my_name = string(msg.name);
                EnterCriticalSection(&data_cs);
                online_users[my_name] = client_socket;
                LeaveCriticalSection(&data_cs); 
                
                cout << "[ONLINE] " << my_name << endl;
                vector<string> my_groups_list = get_user_groups(my_name);

                EnterCriticalSection(&data_cs); 
                for (size_t i = 0; i < my_groups_list.size(); ++i) {
                    string gname = my_groups_list[i];
                    if (groups.find(gname) != groups.end()) {
                        groups[gname].members.push_back(client_socket);
                        cout << "[RE-JOIN] User " << my_name << " da duoc add lai vao RAM cua nhom: " << gname << endl;
                    }
                }
                LeaveCriticalSection(&data_cs);

                sync_client_data(client_socket, my_name);
                
            } else {
                response.type = MSG_LOGIN_FAIL;
                send(client_socket, (char*)&response, sizeof(Message), 0);
            }
        }
        
        // 2. KẾT BẠN (Đã sửa logic hiển thị và phân tán)
        else if (msg.type == MSG_FRIEND_REQ) {
            string sender = my_name;    // Luôn lấy tên thật của người đang login
            string target = msg.target; // Người nhận
            
            // Đảm bảo tin nhắn đi có tên người gửi chuẩn
            strcpy(msg.name, sender.c_str());

            EnterCriticalSection(&data_cs);
            
            // 1. Lưu vào Outbox của mình (Để hiển thị "Đã gửi")
            pending_sent_invites[sender].insert(target);

            bool sent_local = false;

            // 2. Nếu target đang ở Server này -> Lưu Inbox + Báo ngay
            if (online_users.find(target) != online_users.end()) {
                pending_invites[target].insert(sender); // Lưu Inbox cho target
                send(online_users[target], (char*)&msg, sizeof(Message), 0);
                sent_local = true;
                cout << "[LOCAL REQ] " << sender << " -> " << target << endl;
            }
            // Nếu target không online nhưng có trong DB server này (trường hợp server độc lập)
            // Ta vẫn nên lưu pending_invites. Nhưng ở mô hình P2P, ta ưu tiên gửi sang Peer
            // nếu không thấy online.
            
            LeaveCriticalSection(&data_cs);

            // 3. Nếu không thấy ở Local -> Gửi sang Peer
            if (!sent_local && is_connected_to_peer) {
                // msg.name đã là sender, msg.target là target
                send(peer_socket, (char*)&msg, sizeof(Message), 0);
                cout << "[FORWARD REQ] " << sender << " -> " << target << " (qua Peer)" << endl;
            }
        }

        // --- THÊM MỚI: YÊU CẦU LẤY DANH SÁCH LỜI MỜI (Nút Chuông) ---
        else if (msg.type == MSG_REQ_PENDING_LIST) {
            string list_str = "";
            EnterCriticalSection(&data_cs);
            
            // 1. Danh sách người khác mời mình (INBOX)
            if (pending_invites.find(my_name) != pending_invites.end()) {
                set<string>& list = pending_invites[my_name];
                for (auto it = list.begin(); it != list.end(); ++it) {
                    if (list_str.length() > 0) list_str += ",";
                    list_str += "IN:" + *it; // Đánh dấu là Inbox
                }
            }

            // 2. Danh sách mình mời người ta (OUTBOX) -> Khắc phục lỗi q thấy q
            if (pending_sent_invites.find(my_name) != pending_sent_invites.end()) {
                set<string>& list = pending_sent_invites[my_name];
                for (auto it = list.begin(); it != list.end(); ++it) {
                    if (list_str.length() > 0) list_str += ",";
                    list_str += "OUT:" + *it; // Đánh dấu là Outbox
                }
            }
            LeaveCriticalSection(&data_cs);

            Message resp;
            resp.type = MSG_RESP_PENDING_LIST;
            memset(resp.data, 0, sizeof(resp.data));
            if (!list_str.empty()) {
                strncpy(resp.data, list_str.c_str(), 1023);
            }
            send(client_socket, (char*)&resp, sizeof(Message), 0);
        }
        
        // 3. CHẤP NHẬN KẾT BẠN (Đã sửa phân tán)
        else if (msg.type == MSG_FRIEND_ACCEPT) {

            string accepter = msg.name; // qq
            string sender   = msg.target; // q

            // 1. LƯU DB (CHỈ LÚC NÀY MỚI ADD FRIEND)
            add_friend_db(accepter, sender);

            // 2. XÓA PENDING (CHỈ Ở SERVER CỦA ACCEPTER)
            EnterCriticalSection(&data_cs);
            if (pending_invites.find(accepter) != pending_invites.end()) {
                pending_invites[accepter].erase(sender);
            }
            LeaveCriticalSection(&data_cs);

            // 3. GỬI UPDATE CHO NGƯỜI CHẤP NHẬN (CLIENT HIỆN TẠI)
            Message update;
            memset(&update, 0, sizeof(update));
            update.type = MSG_ADD_FRIEND_SUCC;
            strcpy(update.target, sender.c_str()); // qq thấy q trong friend list

            send(client_socket, (char*)&update, sizeof(Message), 0);

            // 4. GỬI UPDATE CHO NGƯỜI GỬI (q)
            bool sent_local = false;

            EnterCriticalSection(&data_cs);
            if (online_users.find(sender) != online_users.end()) {

                Message notify = update;
                strcpy(notify.target, accepter.c_str()); // q thấy qq

                send(online_users[sender], (char*)&notify, sizeof(Message), 0);
                sent_local = true;
            }
            LeaveCriticalSection(&data_cs);

            // 5. NẾU q KHÔNG Ở SERVER NÀY → GỬI SANG PEER
            if (!sent_local && is_connected_to_peer) {
            
            // --- SỬA LẠI ĐOẠN NÀY ---
            Message forward;
            memset(&forward, 0, sizeof(Message));
            
            // QUAN TRỌNG: Giữ type là MSG_FRIEND_ACCEPT để Server kia biết mà lưu DB
            forward.type = MSG_FRIEND_ACCEPT; 
            
            strcpy(forward.name, accepter.c_str()); // Người chấp nhận (qq)
            strcpy(forward.target, sender.c_str()); // Người nhận phản hồi (q)

            send(peer_socket, (char*)&forward, sizeof(Message), 0);
            cout << "[FORWARD ACCEPT] " << accepter << " chap nhan " << sender << endl;
            }
        }
        
        // 4. TẠO NHÓM
        else if (msg.type == MSG_CREATE_GROUP_REQ) {
            string gname(msg.target);
            bool exists = false;

            EnterCriticalSection(&data_cs);
            if (groups.find(gname) != groups.end()) exists = true;
            LeaveCriticalSection(&data_cs);

            if (exists) {
                Message resp;
                resp.type = MSG_CREATE_GROUP_FAIL;
                strcpy(resp.data, "Ten nhom da ton tai!");
                send(client_socket, (char*)&resp, sizeof(Message), 0);
            } else {
                create_group_db(gname, msg.group_pass);
                add_group_member_db(gname, my_name);
                
                EnterCriticalSection(&data_cs);
                GroupInfo g;
                g.password = string(msg.group_pass);
                g.members.push_back(client_socket);
                groups[gname] = g;
                LeaveCriticalSection(&data_cs);

                Message resp; 
                resp.type = MSG_ADD_GROUP_SUCC;
                strcpy(resp.target, gname.c_str());
                send(client_socket, (char*)&resp, sizeof(Message), 0);
            }
        }

        // 5. VÀO NHÓM
        else if (msg.type == MSG_JOIN_GROUP_REQ) {
            string gname(msg.target);
            string pass(msg.group_pass);
            bool ok = false;

            EnterCriticalSection(&data_cs);
            if (groups.find(gname) != groups.end()) {
                if (groups[gname].password == pass) {
                    ok = true;
                    groups[gname].members.push_back(client_socket);
                }
            }
            LeaveCriticalSection(&data_cs);

            if (ok) {
                add_group_member_db(gname, my_name);
                Message resp;
                resp.type = MSG_ADD_GROUP_SUCC;
                strcpy(resp.target, gname.c_str());
                send(client_socket, (char*)&resp, sizeof(Message), 0);
            } else {
                Message resp;
                resp.type = MSG_LOGIN_FAIL;
                send(client_socket, (char*)&resp, sizeof(Message), 0);
            }
        }

        // 6. YÊU CẦU XEM THÀNH VIÊN
        else if (msg.type == MSG_REQ_MEMBER_LIST) {
            vector<string> mems = get_group_members(msg.target);
            
            string mem_str = "";
            for (size_t i = 0; i < mems.size(); ++i) {
                mem_str += mems[i] + ", ";
            }
            if (mem_str.length() > 2) mem_str = mem_str.substr(0, mem_str.length() - 2);
            if (mem_str.empty()) mem_str = "(Chua co thanh vien)";

            Message resp;
            resp.type = MSG_RESP_MEMBER_LIST;
            strcpy(resp.target, msg.target);
            strncpy(resp.data, mem_str.c_str(), 1024);
            send(client_socket, (char*)&resp, sizeof(Message), 0);
        }
        
        // 7. CHAT RIÊNG (Đã sửa phân tán)
        else if (msg.type == MSG_PRIVATE_CHAT) {
            // 1. Lưu tin nhắn tại server NÀY (Server của người gửi)
            save_message(my_name, msg.target, msg.data, MSG_PRIVATE_CHAT);
            
            bool sent_local = false;
            strcpy(msg.name, my_name.c_str()); // Gán người gửi chuẩn

            EnterCriticalSection(&data_cs);
            if (online_users.find(msg.target) != online_users.end()) {
                send(online_users[msg.target], (char*)&msg, sizeof(Message), 0);
                sent_local = true;
            }
            LeaveCriticalSection(&data_cs);

            // 2. Nếu không thấy -> Gửi sang Peer
            // Lưu ý: Bên Peer khi nhận được sẽ tự động lưu vào file lịch sử bên đó 
            // nhờ hàm handle_peer_incoming đã sửa ở trên.
            if (!sent_local && is_connected_to_peer) {
                send(peer_socket, (char*)&msg, sizeof(Message), 0);
            }
        }
        
        // 8. CHAT NHÓM (Đã sửa phân tán)
        else if (msg.type == MSG_GROUP_CHAT) {
             save_message(my_name, msg.target, msg.data, MSG_GROUP_CHAT);
             strcpy(msg.name, my_name.c_str());
             
             // 1. Gửi cho các thành viên đang ở LOCAL (Server này)
             EnterCriticalSection(&data_cs);
             if (groups.find(msg.target) != groups.end()) {
                 vector<SOCKET>& mems = groups[msg.target].members;
                 for (size_t i = 0; i < mems.size(); ++i) {
                     if (mems[i] != client_socket) { // Không gửi lại cho chính người chat
                         send(mems[i], (char*)&msg, sizeof(Message), 0);
                     }
                 }
             }
             LeaveCriticalSection(&data_cs);

             // 2. Gửi sang Peer Server (QUAN TRỌNG)
             // Để bên kia kiểm tra xem có thành viên nào thuộc nhóm này không thì gửi tiếp
             if (is_connected_to_peer) {
                 // msg.target vẫn giữ nguyên là tên nhóm (VD: "IT_Support")
                 // msg.name vẫn là tên người gửi (VD: "UserA")
                 send(peer_socket, (char*)&msg, sizeof(Message), 0);
             }
        }


        // 9. RỜI NHÓM
        else if (msg.type == MSG_LEAVE_GROUP) {
            string gname(msg.target);
            string line_to_remove = gname + "|" + my_name;
            remove_line_from_file("Server/Data/group_members.txt", line_to_remove);

            EnterCriticalSection(&data_cs);
            if (groups.find(gname) != groups.end()) {
                vector<SOCKET> &mems = groups[gname].members;
                for (size_t i = 0; i < mems.size(); ++i) {
                    if (mems[i] == client_socket) {
                        mems.erase(mems.begin() + i);
                        break;
                    }
                }
            }
            LeaveCriticalSection(&data_cs);

            Message resp;
            resp.type = MSG_REMOVE_CONTACT;
            strcpy(resp.target, gname.c_str());
            send(client_socket, (char*)&resp, sizeof(Message), 0);
            
            cout << "[LEAVE] " << my_name << " roi nhom " << gname << endl;
        }

        // 10. HỦY KẾT BẠN
        else if (msg.type == MSG_UNFRIEND) {
            string friend_name(msg.target); // Người bị hủy (B)
            string me(my_name);             // Người hủy (A)
            
            // 1. XÓA DB TẠI SERVER NÀY (Để đảm bảo dữ liệu sạch ngay lập tức)
            string line1 = me + "|" + friend_name;
            string line2 = friend_name + "|" + me;
            remove_line_from_file("Server/Data/friends.txt", line1);
            remove_line_from_file("Server/Data/friends.txt", line2);

            // 2. BÁO CHO CLIENT CỦA MÌNH (Để xóa dòng đó trên UI ngay)
            Message resp;
            resp.type = MSG_REMOVE_CONTACT; 
            strcpy(resp.target, friend_name.c_str());
            send(client_socket, (char*)&resp, sizeof(Message), 0);
            
            cout << "[UNFRIEND] " << me << " huy ket ban voi " << friend_name << endl;

            // 3. XỬ LÝ ĐỒNG BỘ CHO NGƯỜI BỊ HỦY
            bool sent_local = false;
            
            EnterCriticalSection(&data_cs); 
            // Nếu B đang online cùng server -> Báo B xóa UI luôn
            if (online_users.find(friend_name) != online_users.end()) {
                SOCKET friend_socket = online_users[friend_name];
                Message notify;
                notify.type = MSG_REMOVE_CONTACT;
                strcpy(notify.target, me.c_str()); 
                send(friend_socket, (char*)&notify, sizeof(Message), 0);
                sent_local = true;
            }
            LeaveCriticalSection(&data_cs);
            
            // 4. NẾU B KHÔNG Ở SERVER NÀY -> GỬI SANG PEER ĐỂ XÓA DB BÊN ĐÓ
            if (!sent_local && is_connected_to_peer) {
                // Giữ nguyên type MSG_UNFRIEND để bên kia biết là cần xóa DB
                strcpy(msg.name, me.c_str());      // Người hủy
                strcpy(msg.target, friend_name.c_str()); // Người bị hủy
                send(peer_socket, (char*)&msg, sizeof(Message), 0);
                cout << "[SYNC UNFRIEND] Gui yeu cau xoa DB sang Peer." << endl;
            }
        }

        // 11. BẮT ĐẦU NHẬN FILE
        if (msg.type == MSG_FILE_START) {
            string fname(msg.data);
            string sender(msg.name);
            string target(msg.target); // <--- Lấy tên người nhận
            
            time_t now = time(0);
            string new_fname = to_string(now) + "_" + fname;
            string save_path = "Server/Data/Files/" + new_fname;
            
            // Lưu file tại Server này (Local)
            current_file = new ofstream(save_path.c_str(), ios::binary);
            current_filename = new_fname;
            cout << "[FILE START] " << sender << " gui file: " << fname << endl;

            // --- [THÊM] GỬI SANG PEER NẾU CẦN ---
            // Để đơn giản, ta cứ gửi sang Peer luôn để backup/sync
            if (is_connected_to_peer) {
                // Cập nhật lại tên file mới (có timestamp) để bên kia lưu cho đồng bộ
                Message peer_msg = msg;
                strcpy(peer_msg.data, new_fname.c_str()); 
                send(peer_socket, (char*)&peer_msg, sizeof(Message), 0);
            }
        }
        
        // 12. NHẬN DỮ LIỆU FILE (BINARY)
        else if (msg.type == MSG_FILE_DATA) {
            // 1. Ghi vào ổ cứng Server này
            if (current_file && current_file->is_open()) {
                int chunk_len = atoi(msg.password); 
                if (chunk_len > 0 && chunk_len <= 1024) {
                    current_file->write(msg.data, chunk_len);
                }
            }

            // 2. --- [THÊM] CHUYỂN TIẾP SANG PEER ---
            if (is_connected_to_peer) {
                // Gửi nguyên xi gói tin data sang bên kia
                send(peer_socket, (char*)&msg, sizeof(Message), 0);
            }
        }
        
        // 13. KẾT THÚC FILE
        else if (msg.type == MSG_FILE_END) {
            // 1. Đóng file Server này
            if (current_file) {
                current_file->close();
                delete current_file;
                current_file = NULL;
            }
            
            string sender(msg.name);
            string target(msg.target);
            cout << "[FILE END] Da luu file xong." << endl;
            
            // 2. --- [THÊM] BÁO PEER KẾT THÚC ---
            if (is_connected_to_peer) {
                Message peer_msg = msg;
                strcpy(peer_msg.data, current_filename.c_str()); // Gửi tên file đã lưu
                send(peer_socket, (char*)&peer_msg, sizeof(Message), 0);
            }

            // 3. THÔNG BÁO CHO NGƯỜI NHẬN (LOGIC CŨ + MỚI)
            Message notify;
            notify.type = MSG_FILE_NOTIFY;
            strcpy(notify.name, sender.c_str());
            strcpy(notify.target, target.c_str());
            strcpy(notify.data, current_filename.c_str()); 
            
            // Tìm user local để báo
            EnterCriticalSection(&data_cs);
            if (online_users.find(target) != online_users.end()) {
                send(online_users[target], (char*)&notify, sizeof(Message), 0);
            }
            // Nếu là nhóm -> Gửi cho các mem trong nhóm ở local
            else if (groups.find(target) != groups.end()) {
                 vector<SOCKET>& mems = groups[target].members;
                 for (size_t i = 0; i < mems.size(); ++i) {
                     if (mems[i] != client_socket)
                         send(mems[i], (char*)&notify, sizeof(Message), 0);
                 }
            }
            LeaveCriticalSection(&data_cs);
            
            // Lưu lịch sử chat
            string history_content = "[FILE] " + current_filename;
            int type_save = (groups.find(target) != groups.end()) ? MSG_GROUP_CHAT : MSG_PRIVATE_CHAT;
            save_message(sender, target, history_content, type_save);
        }

        // 14. XỬ LÝ YÊU CẦU TẢI FILE TỪ CLIENT
        else if (msg.type == MSG_FILE_DOWNLOAD_REQ) {
            string filename(msg.data);
            string filepath = "Server/Data/Files/" + filename;
            cout << "[DOWNLOAD] Client " << my_name << " yeu cau tai: " << filename << endl;

            ifstream infile(filepath.c_str(), ios::binary | ios::ate);
            if (infile.is_open()) {
                int filesize = infile.tellg(); 
                infile.seekg(0, ios::beg);

                Message start_msg;
                start_msg.type = MSG_FILE_START; 
                sprintf(start_msg.password, "%d", filesize);
                strcpy(start_msg.data, filename.c_str());
                send(client_socket, (char*)&start_msg, sizeof(Message), 0);
                Sleep(10); 

                char buffer[1024];
                while (!infile.eof()) {
                    infile.read(buffer, 1024);
                    int bytes_read = infile.gcount();
                    
                    if (bytes_read > 0) {
                        Message data_msg;
                        data_msg.type = MSG_FILE_DATA;
                        sprintf(data_msg.password, "%d", bytes_read);
                        memcpy(data_msg.data, buffer, bytes_read); 
                        send(client_socket, (char*)&data_msg, sizeof(Message), 0);
                        Sleep(5);
                    }
                }
                infile.close();

                Message end_msg;
                end_msg.type = MSG_FILE_END;
                strcpy(end_msg.data, filename.c_str());
                send(client_socket, (char*)&end_msg, sizeof(Message), 0);
                cout << "[DOWNLOAD] Done." << endl;
            } else {
                cout << "[ERROR] Khong tim thay file: " << filepath << endl;
            }
        }

        // 15. GAME CARO (Đã sửa phân tán)
        else if (msg.type == MSG_GAME_REQ || msg.type == MSG_GAME_ACCEPT || 
                 msg.type == MSG_GAME_MOVE || msg.type == MSG_GAME_END) {
            
            bool sent_local = false;
            EnterCriticalSection(&data_cs);
            if (online_users.find(msg.target) != online_users.end()) {
                strcpy(msg.name, my_name.c_str()); 
                send(online_users[msg.target], (char*)&msg, sizeof(Message), 0);
                sent_local = true;
            }
            LeaveCriticalSection(&data_cs);

            if (!sent_local && is_connected_to_peer) {
                strcpy(msg.name, my_name.c_str());
                send(peer_socket, (char*)&msg, sizeof(Message), 0);
            }
        }
    }

    if (is_logged_in) {
        EnterCriticalSection(&data_cs);
        online_users.erase(my_name);
        LeaveCriticalSection(&data_cs);
        cout << "[OFFLINE] " << my_name << endl;
    }
    closesocket(client_socket);
    return 0;
}

DWORD WINAPI retry_connect_thread(LPVOID) {
    Sleep(2000); // cho peer kịp listen
    try_connect_to_peer();
    return 0;
}

int main() {
    InitializeCriticalSection(&data_cs);
    system("mkdir Server\\Data 2> NUL"); 
    
    init_server_data(); 

    WSADATA wsaData;
    WSAStartup(MAKEWORD(2, 2), &wsaData);

    CreateThread(NULL, 0, retry_connect_thread, NULL, 0, NULL);

    SOCKET server_socket = socket(AF_INET, SOCK_STREAM, 0);
    sockaddr_in server_addr = {AF_INET, htons(MY_PORT)};
    server_addr.sin_addr.s_addr = INADDR_ANY;
    bind(server_socket, (sockaddr*)&server_addr, sizeof(server_addr)); 
    listen(server_socket, 5);

    cout << "=== SERVER FINAL STARTED ===" << endl;

    

    while (true) {
        SOCKET client = accept(server_socket, NULL, NULL);
        if (client != INVALID_SOCKET)
            CreateThread(NULL, 0, handle_client, (LPVOID)client, 0, NULL);
    }
    return 0;
}