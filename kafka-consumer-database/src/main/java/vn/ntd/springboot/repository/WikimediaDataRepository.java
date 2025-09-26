package vn.ntd.springboot.repository;

import org.springframework.data.jpa.repository.JpaRepository;

import vn.ntd.springboot.entity.WikimediaData;

public interface WikimediaDataRepository extends JpaRepository<WikimediaData, Long> {
}
