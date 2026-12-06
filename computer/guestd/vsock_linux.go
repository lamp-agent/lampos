//go:build linux

package guestd

import (
	"context"
	"errors"
	"net"
	"os"
	"strconv"
	"syscall"
	"unsafe"

	"golang.org/x/sys/unix"
)

// Linux UAPI sockaddr_vm. Firecracker assigns the guest CID on its vsock
// device. The host connects to this port via the VMM's private UDS.
type sockaddrVM struct {
	Family, Reserved uint16
	Port, CID        uint32
	Flags            uint8
	Zero             [3]uint8
}
type vsockAddr uint32

func (v vsockAddr) Network() string { return "vsock" }
func (v vsockAddr) String() string  { return "vsock:" + strconv.FormatUint(uint64(v), 10) }

type vsockListener struct {
	f    *os.File
	addr vsockAddr
}

func (v *vsockListener) Addr() net.Addr { return v.addr }
func (v *vsockListener) Close() error   { return v.f.Close() }

type vsockConn struct {
	*os.File
	addr vsockAddr
}

func (v *vsockConn) LocalAddr() net.Addr  { return v.addr }
func (v *vsockConn) RemoteAddr() net.Addr { return vsockAddr(0) }
func (v *vsockConn) CloseWrite() error {
	raw, err := v.SyscallConn()
	if err != nil {
		return err
	}
	var shutdownErr error
	err = raw.Control(func(fd uintptr) { shutdownErr = unix.Shutdown(int(fd), unix.SHUT_WR) })
	return errors.Join(err, shutdownErr)
}

// Firecracker maps a guest connect to CID 2 to the host listener whose UDS
// name ends in "_<port>". Guest-initiated streams carry raw bytes.
func dialHostEgress(ctx context.Context) (net.Conn, error) {
	const port = 17382
	fd, err := unix.Socket(unix.AF_VSOCK, unix.SOCK_STREAM|unix.SOCK_CLOEXEC|unix.SOCK_NONBLOCK, 0)
	if err != nil {
		return nil, err
	}
	f := os.NewFile(uintptr(fd), "host-egress-vsock")
	err = unix.Connect(fd, &unix.SockaddrVM{CID: unix.VMADDR_CID_HOST, Port: port})
	if errors.Is(err, unix.EINPROGRESS) || errors.Is(err, unix.EINTR) {
		var raw syscall.RawConn
		raw, err = f.SyscallConn()
		if err == nil {
			// Wait on the runtime poller. Cancellation also unblocks a VMM
			// that never acknowledges the connection.
			closed := make(chan struct{})
			stop := context.AfterFunc(ctx, func() { f.Close(); close(closed) })
			first := true
			var connectErr error
			err = raw.Write(func(fd uintptr) bool {
				if first {
					first = false
					return false
				}
				code, e := unix.GetsockoptInt(int(fd), unix.SOL_SOCKET, unix.SO_ERROR)
				if e == nil {
					switch unix.Errno(code) {
					case unix.EINPROGRESS, unix.EALREADY, unix.EINTR:
						return false
					case 0:
						// An unconnected descriptor can report a spurious
						// writable edge before the handshake has completed.
						_, e = unix.Getpeername(int(fd))
						if errors.Is(e, unix.ENOTCONN) {
							return false
						}
					default:
						e = unix.Errno(code)
					}
				}
				connectErr = e
				return true
			})
			if !stop() {
				<-closed
				return nil, ctx.Err()
			}
			err = errors.Join(err, connectErr)
		}
	}
	if err != nil {
		f.Close()
		return nil, err
	}
	return &vsockConn{f, vsockAddr(port)}, nil
}
func (v *vsockListener) Accept() (net.Conn, error) {
	raw, err := v.f.SyscallConn()
	if err != nil {
		return nil, err
	}
	var accepted int
	var acceptErr error
	err = raw.Read(func(fd uintptr) bool {
		for {
			n, _, e := syscall.Syscall6(syscall.SYS_ACCEPT4, fd, 0, 0, syscall.SOCK_CLOEXEC|syscall.SOCK_NONBLOCK, 0, 0)
			if e == syscall.EINTR {
				continue
			}
			if e == syscall.EAGAIN {
				return false
			}
			if e != 0 {
				acceptErr = e
			} else {
				accepted = int(n)
			}
			return true
		}
	})
	if err != nil {
		return nil, err
	}
	if acceptErr != nil {
		return nil, acceptErr
	}
	f := os.NewFile(uintptr(accepted), "guest-vsock")
	if f == nil {
		syscall.Close(accepted)
		return nil, errors.New("invalid guest vsock")
	}
	return &vsockConn{f, v.addr}, nil
}
func listenVSock(port uint32) (net.Listener, error) {
	const afVSock = 40
	fd, err := syscall.Socket(afVSock, syscall.SOCK_STREAM|syscall.SOCK_NONBLOCK|syscall.SOCK_CLOEXEC, 0)
	if err != nil {
		return nil, err
	}
	addr := sockaddrVM{Family: afVSock, Port: port, CID: 0xffffffff}
	_, _, e := syscall.Syscall(syscall.SYS_BIND, uintptr(fd), uintptr(unsafe.Pointer(&addr)), unsafe.Sizeof(addr))
	if e != 0 {
		syscall.Close(fd)
		return nil, e
	}
	if err = syscall.Listen(fd, 128); err != nil {
		syscall.Close(fd)
		return nil, err
	}
	return &vsockListener{os.NewFile(uintptr(fd), "guest-vsock-listener"), vsockAddr(port)}, nil
}
