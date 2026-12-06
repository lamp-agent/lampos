package edge

// ToolOperation is the complete allowlist of model-callable workspace operations.
func ToolOperation(name string) string {
	switch name {
	case "edge_read_file":
		return Read
	case "edge_list_files":
		return List
	case "edge_write_file":
		return Write
	case "edge_delete_file":
		return Delete
	case "edge_exec_command":
		return Exec
	case "edge_expose_port":
		return Preview
	default:
		return ""
	}
}
