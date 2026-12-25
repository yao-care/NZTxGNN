---
layout: default
title: Chloramphenicol
parent: Model Prediction Only (L5)
nav_order: 95
evidence_level: L5
indication_count: 8
last_modified_at: 2026-11-19
monitor_inn: "CHLORAMPHENICOL"
predicted_indications: ["diffuse scleroderma", "postinfectious vasculitis", "post-bacterial disorder", "post-infectious syndrome", "infective urethral stricture", "Chagas cardiomyopathy", "infection-related hemolytic uremic syndrome", "punctate epithelial keratoconjunctivitis"]
description: "Chloramphenicol: predicted new indication Diffuse scleroderma (evidence level L5). In New Zealand: 2 Pharmac Schedule items"
---

# Chloramphenicol
{: .fs-9 }

Evidence Level: **L5** | Predicted Indications: **8** 
{: .fs-6 .fw-300 }

---

## Table of Contents
{: .no_toc .text-delta }

1. TOC
{:toc}

---

<div id="pharmacist" markdown="1">

## Pharmacist Assessment Report

</div>

## Chloramphenicol: Diffuse scleroderma
{: .text-alpha }

Note: because the page language is English, the main prediction name is written once without parentheses as required: the title reads "→ diffuse scleroderma".

## One-Sentence Summary

Chloramphenicol is a broad-spectrum antibiotic that blocks bacterial protein synthesis and is marketed in New Zealand as ophthalmic products.
The TxGNN model predicts it may be relevant to **diffuse scleroderma**, but there are **0 clinical trials** and only **4 publications**, all laboratory studies in which chloramphenicol appears to serve as a reporter-assay tool rather than a treatment.
Evidence for this prediction is therefore model-based only.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Diffuse scleroderma |
| TxGNN Prediction Score | 0.9965 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (2 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 2 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Clinical Pharmacology and Microbiology sections of the US FDA-approved prescribing information for chloramphenicol: "Chloramphenicol is a broad-spectrum antibiotic originally isolated from Streptomyces venezuelae. It inhibits bacterial protein synthesis by interfering with the transfer of activated amino acids from soluble RNA to ribosomes." ([DailyMed: chloramphenicol sodium succinate prescribing information, Fresenius Kabi USA, LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=aed29594-211d-49ef-813f-131975a8d0e3), label version 2024-10-10; accessed 2026-11-19.) Chloramphenicol is known as an antibacterial that inhibits bacterial ribosomal protein synthesis, and this is the only mechanistic basis available here.

The link to diffuse scleroderma is weak. The retrieved papers study collagen gene regulation in scleroderma fibroblasts (the alpha1(I) procollagen promoter, Smad3/Sp1/p300, TGF-beta signalling). In these experiments chloramphenicol seems to appear only through the CAT reporter gene used in assays, not as a therapy. They therefore do not show that the drug acts on scleroderma.

Chloramphenicol's blood-related toxicity and its inhibition of mitochondrial protein synthesis also argue against the long-term use a chronic fibrotic disease would require. The high score is not backed by clinical evidence.

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [8702443](https://pubmed.ncbi.nlm.nih.gov/8702443/) | 1996 | In vitro/basic research | Arthritis and Rheumatism | Transcriptional activation of the alpha1(I) procollagen gene in dermal fibroblasts from patients with diffuse systemic sclerosis; role of intronic sequences |
| [9811061](https://pubmed.ncbi.nlm.nih.gov/9811061/) | 1998 | In vitro/basic research | Arthritis and Rheumatism | Promoter elements and transcription factors involved in up-regulated alpha1(I) procollagen expression in systemic sclerosis |
| [11229480](https://pubmed.ncbi.nlm.nih.gov/11229480/) | 2001 | In vitro/basic research | Arthritis and Rheumatism | Blocking TGF-beta signalling prevented up-regulated collagen synthesis in scleroderma fibroblasts |
| [16319104](https://pubmed.ncbi.nlm.nih.gov/16319104/) | 2006 | In vitro/basic research | Rheumatology (Oxford) | Constitutively phosphorylated Smad3 interacts with Sp1 and p300 in scleroderma fibroblasts |

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2368137 | Chlorafast | Chloramphenicol | Eye drops 0.5% | Yes |
| 2576902 | Devatis | Chloramphenicol | Eye oint 1% | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

<!-- review:begin nz-lsmpc-20261225-chloramphenicol-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Chlorafast, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> For the treatment of bacterial conjunctivitis and other superficial ocular infections caused by chloramphenicol-sensitive organisms.

Source: [Chlorafast — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/c/chlorafasteyedrops.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 2368137; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-chloramphenicol-1 -->

## Safety Considerations

Package insert warnings and contraindications were not available in the data compiled for this report. Please refer to the package insert for safety information.

- **Conditions of concern in the reference data** (not label text): kidney disease, liver disease, gallbladder disease, thrombocytopenia, anaemia, aplastic anaemia, agranulocytosis, neutropenia (including congenital forms), peripheral neuropathy, optic neuritis, acute intermittent porphyria and paroxysmal nocturnal haemoglobinuria.
- **Drug Interactions**: 100 interactions were found. Major ones include cisapride and naloxegol. Moderate ones include several sulfonylureas (glimepiride, glipizide, glyburide, chlorpropamide, acetohexamide), repaglinide, saxagliptin, simvastatin, rosuvastatin, metronidazole, budesonide, aprepitant, iron, eliglustat, nitisinone, naldemedine and balsalazide.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The only supporting literature is laboratory work on collagen regulation in which chloramphenicol is not shown to be a therapeutic agent, and there are no clinical trials. The high TxGNN score is not supported by clinical or mechanistic evidence, and the drug's haematological toxicity is a further concern for a chronic condition.

**To proceed, the following is needed:**
- Evidence that chloramphenicol, rather than a reporter assay, has an effect on fibroblast collagen production or disease activity in scleroderma
- Preclinical data on antifibrotic activity at clinically achievable, safe exposures
- Mechanism of action data and package insert safety information
- A route and dosing rationale, since the marketed products in New Zealand are ophthalmic only

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-19 | "Currently, detailed mechanism of action data is not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: chloramphenicol sodium succinate prescribing information, Fresenius Kabi USA, LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=aed29594-211d-49ef-813f-131975a8d0e3) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Chlorafast added as a quotation | Added a sourced section | [Chlorafast — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/c/chlorafasteyedrops.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

