package com.hmdp.controller;

import com.hmdp.dto.Result;
import com.hmdp.utils.UserHolder;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.multipart.MultipartFile;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Locale;
import java.util.Set;
import java.util.UUID;

@RestController
@RequestMapping("/upload")
public class UploadController {
    private static final Set<String> FORMATS = Set.of("jpg", "jpeg", "png", "webp", "gif");
    private final Path root;

    public UploadController(@Value("${cityhub.upload-dir}") String directory) {
        root = Path.of(directory).toAbsolutePath().normalize();
    }

    @PostMapping("/blog")
    public Result uploadImage(@RequestParam("file") MultipartFile image) throws IOException {
        String name = image.getOriginalFilename();
        if (name == null || !name.contains(".") || image.isEmpty()) {
            return Result.fail("图片无效");
        }
        String suffix = name.substring(name.lastIndexOf('.') + 1).toLowerCase(Locale.ROOT);
        if (!FORMATS.contains(suffix)) {
            return Result.fail("不支持的图片类型");
        }
        Path directory = root.resolve("blogs").resolve(UserHolder.getUser().getId().toString());
        Files.createDirectories(directory);
        Path file = directory.resolve(UUID.randomUUID() + "." + suffix);
        image.transferTo(file);
        return Result.ok("/" + root.relativize(file).toString().replace('\\', '/'));
    }

    @DeleteMapping("/blog/delete")
    public Result deleteBlogImg(@RequestParam("name") String name) throws IOException {
        Path directory = root.resolve("blogs").resolve(UserHolder.getUser().getId().toString());
        Path file = root.resolve(name.replaceFirst("^/", "")).normalize();
        if (!directory.equals(file.getParent()) || !Files.isRegularFile(file)
                || !file.toRealPath().startsWith(directory.toRealPath())) {
            return Result.fail("图片不存在或无权删除");
        }
        Files.delete(file);
        return Result.ok();
    }
}
