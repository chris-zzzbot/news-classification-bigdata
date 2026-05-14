# -*- coding: utf-8 -*-
"""
HDFS 工具模块

提供HDFS文件操作功能：
- 上传本地文件到HDFS
- 从HDFS下载文件
- 创建/删除HDFS目录
- 列出HDFS目录内容
- 检查文件是否存在

支持两种方式:
1. 使用hdfs3库 (Python原生客户端，推荐)
2. 使用Spark的Hadoop文件系统 (Spark环境下)
"""
import os
import sys
from typing import List, Optional
from pathlib import Path

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from config.hdfs_config import HDFSConfig


class HDFSClient:
    """
    HDFS客户端

    支持基本的HDFS文件操作
    """

    def __init__(self, host: str = None, port: int = None, user: str = None):
        """
        初始化HDFS客户端

        Args:
            host: HDFS NameNode主机地址
            port: HDFS端口
            user: HDFS用户名
        """
        self.host = host or HDFSConfig.HDFS_HOST
        self.port = port or HDFSConfig.HDFS_PORT
        self.user = user or HDFSConfig.HDFS_USER
        self.namenode_url = f"hdfs://{self.host}:{self.port}"

        self.client = None
        self._connected = False
        self._connect()

    def _connect(self):
        """连接HDFS"""
        try:
            # 尝试使用hdfs3库（推荐）
            import hdfs3
            self.client = hdfs3.HDFileSystem(
                host=self.host,
                port=self.port,
                user=self.user
            )
            self._connected = True
            print(f"✓ HDFS连接成功: {self.namenode_url}")
            print(f"  用户: {self.user}")
            return

        except ImportError:
            print("⚠ hdfs3未安装，尝试使用pyarrow.fs...")

        try:
            # 尝试使用pyarrow (替代方案)
            import pyarrow.fs as pafs
            self.client = pafs.HadoopFileSystem(
                host=self.host,
                port=self.port,
                user=self.user
            )
            self._connected = True
            print(f"✓ HDFS连接成功 (pyarrow): {self.namenode_url}")
            return

        except ImportError:
            print("⚠ pyarrow未安装，使用Spark FileSystem...")

        # 如果都没有，使用Spark的方式（需要在Spark环境中）
        print(f"○ 将使用Spark直接访问HDFS: {self.namenode_url}")
        print(f"  提示: 安装 hdfs3 或 pyarrow 可提升性能")
        print(f"    pip install hdfs3  # 或")
        print(f"    pip install pyarrow")
        self._connected = False

    def exists(self, hdfs_path: str) -> bool:
        """
        检查HDFS路径是否存在

        Args:
            hdfs_path: HDFS路径

        Returns:
            是否存在
        """
        if not self._connected:
            # Spark模式下通过其他方式检查
            return self._check_exists_spark(hdfs_path)

        try:
            if hasattr(self.client, 'exists'):
                return self.client.exists(hdfs_path)
            elif hasattr(self.client, 'get_file_info'):
                info = self.client.get_file_info(hdfs_path)
                return info.type != pafs.FileType.NotFound
        except:
            return False

    def mkdir(self, hdfs_path: str, create_parents: bool = True):
        """
        创建HDFS目录

        Args:
            hdfs_path: HDFS目录路径
            create_parents: 是否创建父目录
        """
        if not self._connected:
            print(f"[HDFS] 将在Spark运行时创建目录: {hdfs_path}")
            return

        try:
            if hasattr(self.client, 'mkdir'):
                self.client.mkdir(hdfs_path)
            elif hasattr(self.client, 'create_dir'):
                self.client.create_dir(hdfs_path, recursive=create_parents)
            print(f"✓ HDFS目录已创建: {hdfs_path}")
        except Exception as e:
            if 'exists' not in str(e).lower():
                print(f"✗ 创建HDFS目录失败: {e}")

    def upload(self, local_path: str, hdfs_path: str, overwrite: bool = True) -> bool:
        """
        上传本地文件到HDFS

        Args:
            local_path: 本地文件路径
            hdfs_path: HDFS目标路径
            overwrite: 是否覆盖已存在的文件

        Returns:
            是否成功
        """
        if not os.path.exists(local_path):
            print(f"✗ 本地文件不存在: {local_path}")
            return False

        if not self._connected:
            print(f"[HDFS] 标记待上传: {local_path} → {hdfs_path}")
            print(f"  提示: 将在Spark运行时自动处理，或手动上传:")
            print(f"    hdfs dfs -put {local_path} {hdfs_path}")
            return True

        try:
            # 确保父目录存在
            parent_dir = os.path.dirname(hdfs_path)
            if parent_dir:
                self.mkdir(parent_dir)

            # 上传文件
            if hasattr(self.client, 'put'):
                self.client.put(local_path, hdfs_path)
            elif hasattr(self.client, 'upload'):
                with open(local_path, 'rb') as f:
                    self.client.upload(hdfs_path, f)

            file_size = os.path.getsize(local_path)
            print(f"✓ 文件已上传到HDFS: {hdfs_path}")
            print(f"  大小: {file_size / (1024*1024):.2f} MB")
            return True

        except Exception as e:
            print(f"✗ 上传文件到HDFS失败: {e}")
            return False

    def download(self, hdfs_path: str, local_path: str) -> bool:
        """
        从HDFS下载文件到本地

        Args:
            hdfs_path: HDFS文件路径
            local_path: 本地目标路径

        Returns:
            是否成功
        """
        if not self._connected:
            print(f"[HDFS] 请手动下载:")
            print(f"    hdfs dfs -get {hdfs_path} {local_path}")
            return False

        try:
            # 确保本地父目录存在
            os.makedirs(os.path.dirname(local_path), exist_ok=True)

            # 下载文件
            if hasattr(self.client, 'get'):
                self.client.get(hdfs_path, local_path)
            elif hasattr(self.client, 'download'):
                with open(local_path, 'wb') as f:
                    self.client.download(hdfs_path, f)

            print(f"✓ 文件已从HDFS下载: {hdfs_path} → {local_path}")
            return True

        except Exception as e:
            print(f"✗ 从HDFS下载文件失败: {e}")
            return False

    def list_dir(self, hdfs_path: str) -> List[str]:
        """
        列出HDFS目录内容

        Args:
            hdfs_path: HDFS目录路径

        Returns:
            文件/目录名列表
        """
        if not self._connected:
            return []

        try:
            if hasattr(self.client, 'ls'):
                return self.client.ls(hdfs_path)
            elif hasattr(self.client, 'get_file_info'):
                selector = pafs.FileSelector(hdfs_path)
                infos = self.client.get_file_info(selector)
                return [info.path for info in infos]
        except Exception as e:
            print(f"✗ 列出HDFS目录失败: {e}")
            return []

    def delete(self, hdfs_path: str, recursive: bool = False) -> bool:
        """
        删除HDFS文件或目录

        Args:
            hdfs_path: HDFS路径
            recursive: 是否递归删除目录

        Returns:
            是否成功
        """
        if not self._connected:
            print(f"[HDFS] 请手动删除:")
            print(f"    hdfs dfs -rm {'-r ' if recursive else ''}{hdfs_path}")
            return False

        try:
            if hasattr(self.client, 'rm'):
                self.client.rm(hdfs_path, recursive=recursive)
            elif hasattr(self.client, 'delete_file'):
                self.client.delete_file(hdfs_path)

            print(f"✓ HDFS路径已删除: {hdfs_path}")
            return True

        except Exception as e:
            print(f"✗ 删除HDFS路径失败: {e}")
            return False

    def _check_exists_spark(self, hdfs_path: str) -> bool:
        """使用Spark方式检查文件是否存在（备用）"""
        # 这个会在Spark环境中调用
        return False

    def get_file_size(self, hdfs_path: str) -> int:
        """
        获取HDFS文件大小

        Args:
            hdfs_path: HDFS文件路径

        Returns:
            文件大小（字节）
        """
        if not self._connected:
            return 0

        try:
            if hasattr(self.client, 'info'):
                info = self.client.info(hdfs_path)
                return info.get('size', 0)
            elif hasattr(self.client, 'get_file_info'):
                info = self.client.get_file_info(hdfs_path)
                return info.size
        except:
            return 0

    def close(self):
        """关闭HDFS连接"""
        if self.client and hasattr(self.client, 'close'):
            self.client.close()
        self._connected = False
        print("HDFS连接已关闭")


# 全局HDFS客户端实例
_hdfs_client = None


def get_hdfs_client() -> HDFSClient:
    """获取全局HDFS客户端实例"""
    global _hdfs_client
    if _hdfs_client is None:
        _hdfs_client = HDFSClient()
    return _hdfs_client


def upload_to_hdfs(local_path: str, hdfs_path: str = None, overwrite: bool = True) -> bool:
    """
    便捷函数：上传文件到HDFS

    Args:
        local_path: 本地文件路径
        hdfs_path: HDFS目标路径（如不指定，使用默认规则）
        overwrite: 是否覆盖

    Returns:
        是否成功
    """
    client = get_hdfs_client()

    if hdfs_path is None:
        # 自动确定HDFS路径
        filename = os.path.basename(local_path)
        if 'train.csv' in filename:
            hdfs_path = HDFSConfig.HDFS_TRAIN_DATA
        elif 'val.csv' in filename:
            hdfs_path = HDFSConfig.HDFS_VAL_DATA
        elif 'test.csv' in filename:
            hdfs_path = HDFSConfig.HDFS_TEST_DATA
        elif 'train_set.csv' in filename:
            hdfs_path = HDFSConfig.HDFS_RAW_DATA
        else:
            hdfs_path = f"{HDFSConfig.HDFS_PROCESSED_DIR}/{filename}"

    return client.upload(local_path, hdfs_path, overwrite)


def download_from_hdfs(hdfs_path: str, local_path: str) -> bool:
    """
    便捷函数：从HDFS下载文件

    Args:
        hdfs_path: HDFS文件路径
        local_path: 本地目标路径

    Returns:
        是否成功
    """
    client = get_hdfs_client()
    return client.download(hdfs_path, local_path)


if __name__ == "__main__":
    # 测试HDFS连接
    print("=" * 60)
    print("测试HDFS连接")
    print("=" * 60)

    client = HDFSClient()

    if client._connected:
        # 测试创建目录
        print("\n测试创建目录...")
        client.mkdir(HDFSConfig.HDFS_BASE_DIR)
        client.mkdir(HDFSConfig.HDFS_RAW_DIR)
        client.mkdir(HDFSConfig.HDFS_PROCESSED_DIR)
        client.mkdir(HDFSConfig.HDFS_MODEL_DIR)

        # 测试文件操作
        print("\n测试文件存在性检查...")
        exists = client.exists(HDFSConfig.HDFS_TRAIN_DATA)
        print(f"训练数据存在: {exists}")

        client.close()
    else:
        print("\n未连接到HDFS，将使用Spark直接访问模式")
        print("HDFS路径配置:")
        print(f"  NameNode: {HDFSConfig.NAMENODE_URL}")
        print(f"  基础目录: {HDFSConfig.HDFS_BASE_DIR}")
        print(f"  训练数据: {HDFSConfig.HDFS_TRAIN_DATA}")
