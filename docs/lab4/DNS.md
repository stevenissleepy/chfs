# Hands-on 4

**Hand out: Dec 2, 2025**

**Deadline: 23:59 Dec 9, 2025**

Read the following hands-on. Do as instructed, and submit your solutions in English or Chinese for the following quizes. Upload your answers to Canvas in a .pdf file. This hands-on would help you learn more about the Internet's Domain Name System (DNS).

## Q1: What's the role of DNS? Please describe it using your own words. Meanwhile explore and explain your experiment results

We introduce a useful tool--- dig (Domain Information Groper), similar to nslookup. You may type nslookup <www.baidu.com> to the terminal on your Windows. Either Windows, Ubuntu and MacOS has dig (sudo apt install dnsutils/brew install dig).

```bash
cse@cse-lab:~$ dig www.baidu.com

; <<>> DiG 9.18.39-0ubuntu0.22.04.2-Ubuntu <<>> www.baidu.com
;; global options: +cmd
;; Got answer:
;; ->>HEADER<<- opcode: QUERY, status: NOERROR, id: 49907
;; flags: qr rd ra; QUERY: 1, ANSWER: 4, AUTHORITY: 0, ADDITIONAL: 1

;; OPT PSEUDOSECTION:
; EDNS: version: 0, flags:; udp: 512
;; QUESTION SECTION:
;www.baidu.com.   IN A

;; ANSWER SECTION:
www.baidu.com.  970 IN CNAME www.a.shifen.com.
www.a.shifen.com. 4 IN CNAME www.wshifen.comd
www.wshifen.com. 23 IN A 103.235.46.102
www.wshifen.com. 23 IN A 103.235.46.115

;; Query time: 55 msec
;; SERVER: 8.8.8.8#53(8.8.8.8) (UDP)
;; WHEN: Tue Dec 02 07:58:50 UTC 2025
;; MSG SIZE  rcvd: 127
```

The five fields in `ANSWER SECTION` are name, expiration time, class, type, data. You can understand the function of DNS through the results in the answer section.
We can use dig +short <www.baidu.com> for a short result of the domain. When you want to find the domain name of some IP, try `dig -x 8.8.8.8`. Many other interesting options like `-f`, `+domain` and `+trace` are free to try. Refer to `man dig` and take a fun tour.

## How can you ask a specific DNS server (instead of the default) for information about a domain name? For example, once the default server crashes and you wish to ask the other server 8.8.8.8, what command should you use?

Dig only prints the final result of the recursive search. You can mimic the individual steps of a recursive search by sending a request to a particular DNS server and asking for no recursion using the `+norecurse` flag. For example, to send a non-recursive query to one of the root servers:

```bash
dig @a.root-servers.net www.baidu.com +norecurse
```

As can be seen, the server does not know the answer and instead provides information about the servers most likely to offer authoritative information.

## Q3: Do you know the process of solving the domain name of "ipads.se.sjtu.edu.cn"? How many queries did it take to find the IP address for ipads? List the commands that you used.

Assuming a DNS resolver knows nothing else about a name, it will ask a well-known root server. The root servers on the Internet are in the domain root-servers.net, and one way to get a list of them is with the command:

```bash
dig . ns
```

Use dig to ask one of the root servers the address of ipads.se.sjtu.edu.cn, without recursion.

It is unlikely that these servers know the answer, so they will refer you to a server (or list of servers) that might know. Go through the root hierarchy without recursion, follow the referrals manually until you have found the address.

**Hint:** you should start from "cn".

## Q4: Did the default server have the answer in its cache? How do you know?

**Hint:** For each query that you run, please keep track of how long it took to get a response. If this information was cached, please find another host name that is not cached and *do differential testing*.
