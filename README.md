# kvStore


## Project Summary Report

##Project Overview:

The project involves implementing a storage system using a combination of LSM (Log-Structured Merge) Trees, Write-Ahead Logging (WAL), an in-memory database (MemDBTree), and SST (Sorted String Table) Files. These components work together to provide an efficient and durable storage solution.

### Components:

# LSM Tree:

The LSM Tree is a disk-based data structure optimized for write-intensive workloads.
It maintains multiple levels of sorted key-value pairs to optimize read and write operations.
The levels include a memtable (in-memory structure), an in-memory immutable memtable, and a series of SSTables on disk.
Write-Ahead Logging (WAL):

The Write-Ahead Log is used for durability and crash recovery.
It ensures that changes to the LSM Tree are recorded in a log before being applied to the in-memory and on-disk structures.
MemDBTree (In-Memory Database Tree):

# MemDBTree is an in-memory representation of the LSM Tree.
It allows for faster read and write operations as data is stored and manipulated in memory.
Provides methods for getting, setting, and deleting key-value pairs.
SST File (Sorted String Table File):

The Memtable is an in-memory data structure that serves as the first level of the LSM Tree.
New write operations are initially stored in the Memtable for quick and efficient write access.
When the Memtable reaches a certain size, it is flushed to disk as an immutable SSTable.

# The SST File represents the on-disk storage structure of the LSM Tree.
It stores sorted key-value pairs in a durable format, enabling efficient retrieval.
Implements methods for reading, writing, and managing entries in the file.
SST File Implementation:

The SSTFile implementation manages the interactions between the in-memory tree (TreeNode), on-disk SST files, and various metadata. Key functionalities include:

Once the Memtable is flushed to disk, it becomes an immutable SSTable.
Immutable SSTables prevent modifications, ensuring consistency and simplifying read operations.
Immutable SSTables are sequentially written to disk, optimizing write performance.

File Operations:
Proper opening and closing of files for each operation to ensure file integrity.
Metadata Handling:
Writing and updating metadata at the beginning of the file, including magic numbers, entry counts, and version information.
Checksum Validation:
Calculating and validating CRC32 checksums to ensure the integrity of the file contents.
Read and Write Operations:
Reading and writing key-value pairs to and from the file, with appropriate error handling.
LSM Tree Interaction:
Synchronizing with the in-memory tree for efficient retrieval and storage of data.



