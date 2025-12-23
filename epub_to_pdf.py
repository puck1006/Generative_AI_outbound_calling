import ebooklib
from ebooklib import epub
from bs4 import BeautifulSoup
from xhtml2pdf import pisa
import os
import sys
import tempfile
import shutil

def epub2pdf(epub_path, pdf_path):
    print(f"Reading {epub_path}...")
    book = epub.read_epub(epub_path)
    
    # Create a temporary directory for images
    with tempfile.TemporaryDirectory() as temp_dir:
        print(f"Extracting images to {temp_dir}...")
        
        # Extract all images
        image_map = {}
        for item in book.get_items():
            if item.get_type() == ebooklib.ITEM_IMAGE:
                # Get the image file name
                image_name = os.path.basename(item.get_name())
                image_path = os.path.join(temp_dir, image_name)
                
                # Write image to temp dir
                with open(image_path, 'wb') as f:
                    f.write(item.get_content())
                
                # Store mapping from original name/path to new absolute path
                # EPUBs can have different internal structures, so we might need to be careful
                # Usually images are in an OEBPS/Images folder or similar
                image_map[item.get_name()] = image_path
                image_map[image_name] = image_path # Fallback for simple filenames

        chapters = []
        for item in book.get_items():
            if item.get_type() == ebooklib.ITEM_DOCUMENT:
                chapters.append(item.get_content())

        print(f"Found {len(chapters)} chapters.")
        
        # Combine all chapters into one HTML content
        # We need to handle Chinese characters, so we might need a font that supports them
        # xhtml2pdf has some default fonts, but for Chinese it might need configuration.
        # However, let's first solve the image issue.
        
        # Basic CSS to help with images
        css = """
        <style>
            @page {
                size: a4 portrait;
                margin: 2cm;
            }
            img {
                max-width: 100%;
                height: auto;
            }
            body {
                font-family: "Helvetica", "Arial", sans-serif; 
            }
        </style>
        """
        
        full_html = f"<html><head><meta charset='utf-8'>{css}</head><body>"
        
        for i, html_content in enumerate(chapters):
            try:
                soup = BeautifulSoup(html_content, 'html.parser')
                
                # Fix image paths
                for img in soup.find_all('img'):
                    src = img.get('src')
                    if src:
                        # Try to match the src with extracted images
                        # src might be relative like "../Images/image.jpg"
                        filename = os.path.basename(src)
                        if filename in image_map:
                            img['src'] = image_map[filename]
                        else:
                            # Try to find by full item name if possible (harder without knowing relative context)
                            pass
                            
                body = soup.find('body')
                if body:
                    full_html += str(body.decode_contents()) + "<br/><br/>"
            except Exception as e:
                print(f"Error parsing chapter {i}: {e}")
                
        full_html += "</body></html>"
        
        # Convert to PDF
        print("Generating PDF...")
        with open(pdf_path, "wb") as pdf_file:
            pisa_status = pisa.CreatePDF(
                full_html,                # the HTML to convert
                dest=pdf_file             # file handle to recieve result
            )

        if pisa_status.err:
            print(f"Error generating PDF: {pisa_status.err}")
        else:
            print(f"Successfully converted {epub_path} to {pdf_path}")

if __name__ == "__main__":
    epub_file = "关于说话的一切.epub"
    pdf_file = "关于说话的一切.pdf"
    
    if not os.path.exists(epub_file):
        print(f"Error: {epub_file} not found.")
        sys.exit(1)
        
    epub2pdf(epub_file, pdf_file)
